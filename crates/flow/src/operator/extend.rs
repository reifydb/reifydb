// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_schema::{FieldRef, Schema, SchemaRef};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	expression::Expression,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	internal_err,
	value::batch::empty_batch,
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_routine_abi::{registry::Routines, value_call::rows_layout};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{error::ValueError, value::system_columns::SystemColumn};
use tracing::instrument;

use crate::{
	context::FlowContext,
	operator::{
		dictionary::{BoundExpressions, BoundLiterals},
		forwarded,
		map::schema_column,
		project_rows, schema_context, schema_input_layout,
	},
	txn::Find,
};

pub struct ExtendOperator {
	parent_schema: Option<SchemaRef>,
	decoded_schema: Option<SchemaRef>,
	input_system: Vec<SystemColumn>,
	input_layout: Option<RowLayout>,
	operator: OperatorId,
	expressions: BoundExpressions,
	routines: Routines,
	runtime_context: RuntimeContext,
	ctx: Arc<FlowContext>,
}

impl ExtendOperator {
	pub fn new(
		parent_schema: Option<SchemaRef>,
		operator: OperatorId,
		expressions: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
		ctx: Arc<FlowContext>,
	) -> Result<Self, ValueError> {
		Ok(Self {
			parent_schema,
			decoded_schema: None,
			input_system: Vec::new(),
			input_layout: None,
			operator,
			expressions: BoundExpressions::new(expressions, true),
			routines,
			runtime_context,
			ctx,
		})
	}

	pub fn with_decoded_schema(mut self, decoded_schema: Option<SchemaRef>) -> Self {
		self.decoded_schema = decoded_schema;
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
		let Some(parent) = self.parent_schema.as_ref() else {
			return Ok(None);
		};
		let mut fields: Vec<FieldRef> = parent.fields().iter().cloned().collect();
		let typing = self.decoded_schema.as_ref().unwrap_or(parent);
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let ctx = schema_context(Some(typing), &self.routines, &self.runtime_context, &self.ctx, &statement);
		fields.extend(self
			.expressions
			.expressions()
			.iter()
			.map(|expr| schema_column(Some(parent), expr, &ResolvedExpr::new(expr.clone()), &ctx)));
		Ok(Some(RowLayout::from_schema(&Schema::new(fields))?
			.with_system_columns(forwarded(&self.input_system))?))
	}

	#[instrument(name = "flow::operator::extend::extend", level = "trace", skip_all, fields(rows = rows.len()))]
	fn extend<T: Find + ?Sized>(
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
			return internal_err!("extend {} has no input layout", self.operator.0);
		};
		let layout = rows_layout(input, rows)?;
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
		self.expressions.bind(txn, literals, &layout, &session)?;
		let bound =
			self.expressions.rows(txn, literals.as_ref().expect("the literals were bound above"), rows)?;
		project_rows(
			&layout,
			rows,
			&bound,
			self.expressions.exprs(),
			true,
			&forwarded(&self.input_system),
			statement,
		)
	}
}

impl ExtendOperator {
	pub fn id(&self) -> OperatorId {
		self.operator
	}

	pub fn apply<T: Find + ?Sized>(&mut self, txn: &mut T, change: Change) -> Result<Change, ValueError> {
		let input = match &self.input_layout {
			Some(layout) => Some(layout.clone()),
			None => schema_input_layout(self.parent_schema.as_ref(), &self.input_system)?,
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
					let extended =
						self.extend(txn, &mut literals, input.as_ref(), &post, &statement)?;
					if !extended.is_empty() {
						result.push(Diff::insert(extended));
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					let extended_post =
						self.extend(txn, &mut literals, input.as_ref(), &post, &statement)?;
					let extended_pre =
						self.extend(txn, &mut literals, input.as_ref(), &pre, &statement)?;
					if !extended_post.is_empty() {
						result.push(Diff::update(extended_pre, extended_post));
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					let extended_pre =
						self.extend(txn, &mut literals, input.as_ref(), &pre, &statement)?;
					if !extended_pre.is_empty() {
						result.push(Diff::remove(extended_pre));
					}
				}
			}
		}

		Ok(Change::from_flow(self.operator, change.version, result, change.changed_at))
	}
}
