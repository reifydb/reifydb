// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{FieldRef, Schema, SchemaRef};
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	expression::{Expression, name::display_label},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	value::{
		batch::empty_batch,
		column::factory::{column_reference, rename_keeping_tag, tag_label},
	},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	value::{
		system_columns::SystemColumn,
		value_type::{
			ValueType,
			field::{FieldType, is_sumtype_tag, to_field},
		},
	},
};
use tracing::instrument;

use crate::{
	context::FlowContext,
	operator::{
		dictionary::{BoundExpressions, BoundLiterals},
		forward_system_columns, forwarded, schema_context, with_system_columns_of,
	},
	txn::Find,
};

pub struct MapOperator {
	parent_schema: Option<SchemaRef>,
	decoded_schema: Option<SchemaRef>,
	input_system: Vec<SystemColumn>,
	operator: OperatorId,
	expressions: BoundExpressions,
	labels: Vec<String>,
	references: Vec<Option<String>>,
	routines: Routines,
	runtime_context: RuntimeContext,
	ctx: Arc<FlowContext>,
}

impl MapOperator {
	pub fn new(
		parent_schema: Option<SchemaRef>,
		operator: OperatorId,
		expressions: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		let labels = expressions.iter().map(|expr| display_label(expr).text().to_string()).collect();
		let references = expressions.iter().map(column_reference).collect();

		Ok(Self {
			parent_schema,
			decoded_schema: None,
			input_system: Vec::new(),
			operator,
			expressions: BoundExpressions::new(expressions, true),
			labels,
			references,
			routines,
			runtime_context,
			ctx,
		})
	}

	pub fn with_decoded_schema(mut self, decoded_schema: Option<SchemaRef>) -> Self {
		self.decoded_schema = decoded_schema;
		self
	}

	pub fn with_input_system(mut self, input_system: Vec<SystemColumn>) -> Self {
		self.input_system = input_system;
		self
	}

	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		let parent = self.parent_schema.as_ref();
		let typing = self.decoded_schema.as_ref().or(parent);
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let ctx = schema_context(typing, &self.routines, &self.runtime_context, &self.ctx, &statement);
		let schema = Schema::new(
			self.expressions
				.expressions()
				.iter()
				.map(|expr| schema_column(parent, expr, &ResolvedExpr::new(expr.clone()), &ctx))
				.collect::<Vec<FieldRef>>(),
		);
		Ok(Some(RowLayout::from_schema(&schema)?.with_system_columns(forwarded(&self.input_system))?))
	}

	#[instrument(name = "flow::operator::map::project", level = "trace", skip_all, fields(rows = columns.num_rows()))]
	fn project<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		columns: &RecordBatch,
		statement: &StatementContext,
	) -> Result<RecordBatch, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(empty_batch());
		}

		let session = EvalContext {
			params: &self.ctx.params,
			symbols: &self.ctx.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement,
			identity: self.ctx.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		let (bound, lowered_expressions) = self.expressions.bind(txn, literals, columns)?;
		let exec_ctx = session.with_eval(bound, row_count);

		let mut result_columns = Vec::with_capacity(self.labels.len());

		let evaluated =
			ResolvedExpr::evaluate_each(&exec_ctx, &lowered_expressions.iter().collect::<Vec<_>>())?;
		for ((evaluated_col, label), reference) in evaluated.into_iter().zip(&self.labels).zip(&self.references)
		{
			result_columns.push(rename_keeping_tag(
				evaluated_col,
				label,
				reference
					.as_deref()
					.is_some_and(|name| columns.schema_ref().field_with_name(name).is_err()),
			));
		}

		forward_system_columns(&with_system_columns_of(result_columns, columns)?)
	}
}

pub fn schema_column(
	parent: Option<&SchemaRef>,
	expression: &Expression,
	lowered: &ResolvedExpr,
	ctx: &EvalContext,
) -> FieldRef {
	let source = match expression {
		Expression::Alias(alias) => alias.expression.as_ref(),
		other => other,
	};
	let label = display_label(expression);
	let (parent_field, resolved) = match (parent, source) {
		(Some(parent), Expression::Column(column)) => {
			let name = column.0.name.text();
			match parent.field_with_name(name) {
				Ok(field) => (Some(field), false),
				Err(_) => (
					parent.field_with_name(&format!("{name}_tag"))
						.ok()
						.filter(|field| is_sumtype_tag(field)),
					true,
				),
			}
		}
		_ => (None, false),
	};
	match parent_field.cloned().or_else(|| lowered.output_field(ctx).map(|field| field.as_ref().clone())) {
		Some(field) => {
			let name = match resolved {
				true => tag_label(&field, label.text()),
				false => label.text().to_string(),
			};
			Arc::new(field.with_name(name))
		}
		None => Arc::new(to_field(label.text(), &FieldType::from(ValueType::Any))),
	}
}

impl MapOperator {
	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn apply<T: Find + ?Sized>(&mut self, txn: &mut T, change: Change) -> Result<Change, ValueError> {
		let mut result = Vec::new();
		let mut literals = None;
		let statement = StatementContext {
			time: change.changed_at,
		};

		for diff in change.diffs.into_iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => {
					let projected = self.project(txn, &mut literals, &post, &statement)?;

					if projected.num_columns() > 0 {
						result.push(Diff::insert(projected));
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					let projected_post = self.project(txn, &mut literals, &post, &statement)?;
					let projected_pre = self.project(txn, &mut literals, &pre, &statement)?;

					if projected_post.num_columns() > 0 {
						result.push(Diff::update(projected_pre, projected_post));
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					let projected_pre = self.project(txn, &mut literals, &pre, &statement)?;
					if projected_pre.num_columns() > 0 {
						result.push(Diff::remove(projected_pre));
					}
				}
			}
		}

		Ok(Change::from_flow(self.operator, change.version, result, change.changed_at))
	}
}
