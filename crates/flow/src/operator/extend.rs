// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_codec::row::{
	layout::{RowLayout, rows_layout},
	view::Row,
};
use reifydb_model::{
	error::diagnostic::query::extend_duplicate_column,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
	internal_err,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_evaluate::expression::context::EvalContext;
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error,
	error::ValueError,
	value::{system_columns::SystemColumn, value_type::field::FieldType},
};
use tracing::instrument;

use crate::{
	context::FlowContext,
	operator::{
		dictionary::{BoundExpressions, BoundLiterals},
		forwarded, layout_context,
		map::layout_column,
		parent_input_layout, project_rows, typing_layout,
	},
	txn::Find,
};

pub struct ExtendOperator {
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

impl ExtendOperator {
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

	pub fn check_names(&self) -> Result<(), ValueError> {
		let Some(parent) = self.parent_layout.as_ref() else {
			return Ok(());
		};
		let typing = typing_layout(self.decoded_layout.as_ref(), Some(parent), &self.input_system)?;
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let ctx = layout_context(&self.routines, &self.runtime_context, &self.ctx, &statement);
		let mut names: HashSet<String> = parent.columns().iter().map(|column| column.name.clone()).collect();
		for expression in self.expressions.expressions() {
			let (name, _) = layout_column(Some(parent), typing.as_ref(), expression, &ctx)?;
			if names.contains(&name) {
				return Err(error!(extend_duplicate_column(display_label(expression), &name)));
			}
			names.insert(name);
		}
		Ok(())
	}

	pub fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		let Some(parent) = self.parent_layout.as_ref() else {
			return Ok(None);
		};
		let mut columns: Vec<(String, FieldType)> = parent
			.columns()
			.iter()
			.map(|column| (column.name.clone(), column.field_type.clone()))
			.collect();
		let typing = typing_layout(self.decoded_layout.as_ref(), Some(parent), &self.input_system)?;
		let statement = StatementContext {
			time: self.runtime_context.clock.now(),
		};
		let ctx = layout_context(&self.routines, &self.runtime_context, &self.ctx, &statement);
		for expr in self.expressions.expressions() {
			columns.push(layout_column(Some(parent), typing.as_ref(), expr, &ctx)?);
		}
		Ok(Some(RowLayout::overlay(columns)?.with_system_columns(forwarded(&self.input_system))?))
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
