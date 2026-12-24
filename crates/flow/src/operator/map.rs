// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	internal_err,
};
use reifydb_routine_abi::{registry::Routines, value_call::rows_layout};
use reifydb_rql_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_rql_expression::{Expression, name::display_label};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	value::{
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use crate::{
	context::FlowContext,
	operator::{
		dictionary::{BoundExpressions, BoundLiterals},
		forwarded, layout_context, parent_input_layout, project_rows, typing_layout,
	},
	txn::Find,
};

pub struct MapOperator {
	parent_layout: Option<RowLayout>,
	decoded_layout: Option<RowLayout>,
	input_system: Vec<SystemColumn>,
	input_layout: Option<RowLayout>,
	operator: OperatorId,
	expressions: BoundExpressions,
	routines: Routines,
	runtime_context: RuntimeContext,
	ctx: Arc<FlowContext>,
}

impl MapOperator {
	pub fn new(
		parent_layout: Option<RowLayout>,
		operator: OperatorId,
		expressions: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		Ok(Self {
			parent_layout,
			decoded_layout: None,
			input_system: Vec::new(),
			input_layout: None,
			operator,
			expressions: BoundExpressions::new(expressions, true),
			routines,
			runtime_context,
			ctx,
		})
	}

	pub fn with_decoded_layout(mut self, decoded_layout: Option<RowLayout>) -> Self {
		self.decoded_layout = decoded_layout;
		self
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub fn with_input_system(mut self, input_system: Vec<SystemColumn>) -> Self {
		self.input_system = input_system;
		self
	}

	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		let parent = self.parent_layout.as_ref();
		let typing = typing_layout(self.decoded_layout.as_ref(), parent, &self.input_system)?;
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let ctx = layout_context(&self.routines, &self.runtime_context, &self.ctx, &statement);
		let columns = self
			.expressions
			.expressions()
			.iter()
			.map(|expr| layout_column(parent, typing.as_ref(), expr, &ctx))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Some(RowLayout::overlay(columns)?.with_system_columns(forwarded(&self.input_system))?))
	}

	#[instrument(name = "flow::operator::map::project", level = "trace", skip_all, fields(rows = rows.len()))]
	fn project<T: Find + ?Sized>(
		&mut self,
		txn: &mut T,
		literals: &mut Option<BoundLiterals>,
		input: Option<&RowLayout>,
		rows: &[Row],
		statement: &StatementContext,
	) -> Result<Vec<Row>, ValueError> {
		if rows.is_empty() {
			return Ok(Vec::new());
		}
		let Some(input) = input else {
			return internal_err!("map {} has no input layout", self.operator.0);
		};
		let layout = rows_layout(input, rows)?;
		let session = EvalContext {
			params: &self.ctx.params,
			symbols: &self.ctx.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement,
			identity: self.ctx.identity,
			target: None,
			take: None,
		};
		self.expressions.bind(txn, literals, &layout, &session)?;
		let literals = literals.as_ref().expect("the literals were bound above");
		let bound = self.expressions.rows(txn, literals, rows)?;
		project_rows(
			&layout,
			rows,
			&bound,
			self.expressions.exprs(literals),
			false,
			&forwarded(&self.input_system),
			statement,
		)
	}
}

pub fn layout_column(
	parent: Option<&RowLayout>,
	typing: Option<&RowLayout>,
	expression: &Expression,
	ctx: &EvalContext,
) -> Result<(String, FieldType), ValueError> {
	let source = match expression {
		Expression::Alias(alias) => alias.expression.as_ref(),
		other => other,
	};
	let label = display_label(expression);
	let column_named = |parent: &RowLayout, name: &str| {
		parent.columns().iter().find(|column| column.name == name).map(|column| column.field_type.clone())
	};
	let (parent_field, resolved) = match (parent, source) {
		(Some(parent), Expression::Column(column)) => {
			let name = column.0.name.text();
			match column_named(parent, name) {
				Some(field_type) => (Some(field_type), false),
				None => (
					column_named(parent, &format!("{name}_tag"))
						.filter(|field_type| field_type.sumtype.is_some()),
					true,
				),
			}
		}
		_ => (None, false),
	};
	let field_type = match (parent_field, typing) {
		(Some(field_type), _) => Some(field_type),
		(None, Some(typing)) => Some(RowExpr::bind(expression, typing, ctx)?.field_type()?),
		(None, None) => bind_without_layout(expression, ctx)?,
	};
	Ok(match field_type {
		Some(field_type) => {
			let name = match resolved && field_type.sumtype.is_some() && !label.text().ends_with("_tag") {
				true => format!("{}_tag", label.text()),
				false => label.text().to_string(),
			};
			(name, field_type)
		}
		None => (label.text().to_string(), FieldType::from(ValueType::Any)),
	})
}

pub fn bind_without_layout(expression: &Expression, ctx: &EvalContext) -> Result<Option<FieldType>, ValueError> {
	match RowExpr::bind(expression, &RowLayout::empty(), ctx) {
		Ok(bound) => bound.field_type().map(Some),
		Err(err) if err.0.code == "QUERY_001" => Ok(None),
		Err(err) => Err(err),
	}
}

impl MapOperator {
	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn apply<T: Find + ?Sized>(&mut self, txn: &mut T, change: Change) -> Result<Change, ValueError> {
		let input = match &self.input_layout {
			Some(layout) => Some(layout.clone()),
			None => parent_input_layout(self.parent_layout.as_ref(), &self.input_system)?,
		};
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
					let projected =
						self.project(txn, &mut literals, input.as_ref(), &post, &statement)?;
					if !projected.is_empty() {
						result.push(Diff::insert(projected));
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					let projected_post =
						self.project(txn, &mut literals, input.as_ref(), &post, &statement)?;
					let projected_pre =
						self.project(txn, &mut literals, input.as_ref(), &pre, &statement)?;
					if !projected_post.is_empty() {
						result.push(Diff::update(projected_pre, projected_post));
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					let projected_pre =
						self.project(txn, &mut literals, input.as_ref(), &pre, &statement)?;
					if !projected_pre.is_empty() {
						result.push(Diff::remove(projected_pre));
					}
				}
			}
		}

		Ok(Change::from_flow(self.operator, change.version, result, change.changed_at))
	}
}
