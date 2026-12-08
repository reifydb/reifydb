// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::expression::{Expression, name::display_label};
use reifydb_evaluate::tree::row::{RowExpr, overlay_row};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};
use tracing::instrument;

use crate::{
	error::EngineError,
	vm::volcano::{
		layout::NO_COLUMNS,
		query::{QueryContext, QueryNode, eval_context_from_query},
	},
};

struct Check {
	expression: Expression,
	expr: RowExpr,
}

fn bind_checks(
	expressions: Vec<Expression>,
	layout: &RowLayout,
	context: &QueryContext,
) -> Result<Vec<Check>, ValueError> {
	let session = eval_context_from_query(context);
	let bind_ctx = session.with_eval_empty();
	let mut checks = Vec::with_capacity(expressions.len());
	for expression in expressions {
		let expr = RowExpr::bind(&expression, layout, &bind_ctx)?;
		let is_boolean = expr
			.field_type()?
			.value_type
			.as_ref()
			.is_some_and(|value_type| *value_type.inner_type() == ValueType::Bool);
		if !is_boolean {
			return Err(failed(&expression, "assert expression must evaluate to a boolean".to_string()));
		}
		checks.push(Check {
			expression,
			expr,
		});
	}
	Ok(checks)
}

fn failed(expression: &Expression, message: String) -> ValueError {
	EngineError::AssertionFailed {
		fragment: expression.full_fragment_owned(),
		message,
		expression: Some(display_label(expression).text().to_string()),
	}
	.into()
}

#[instrument(level = "trace", skip_all, name = "volcano::assert::verify")]
fn verify(checks: &[Check], row: &Row, message: &Option<String>, context: &QueryContext) -> Result<(), ValueError> {
	for check in checks {
		match check.expr.eval(row, &context.statement)? {
			Value::Bool(true) => {}
			Value::Bool(false)
			| Value::None {
				..
			} => return Err(failed(&check.expression, message.clone().unwrap_or_default())),
			_ => {
				return Err(failed(
					&check.expression,
					"assert expression must evaluate to a boolean".to_string(),
				));
			}
		}
	}
	Ok(())
}

pub(crate) struct AssertNode {
	input: Box<dyn QueryNode>,
	checks: Vec<Check>,
	message: Option<String>,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
}

impl AssertNode {
	#[instrument(level = "trace", skip_all, name = "volcano::assert::compile")]
	pub fn new(
		input: Box<dyn QueryNode>,
		expressions: Vec<Expression>,
		message: Option<String>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		let (checks, unbound) = match bind_checks(expressions, input.layout(), &context) {
			Ok(checks) => (checks, None),
			Err(error) => (Vec::new(), Some(error)),
		};
		Ok(Self {
			input,
			checks,
			message,
			unbound,
			context,
		})
	}
}

impl QueryNode for AssertNode {
	fn layout(&self) -> &RowLayout {
		self.input.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::assert::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = self.input.next(rx, ctx)? else {
			return Ok(None);
		};
		verify(&self.checks, &row, &self.message, &self.context)?;
		Ok(Some(row))
	}
}

pub(crate) struct AssertWithoutInputNode {
	checks: Vec<Check>,
	message: Option<String>,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
	done: bool,
}

impl AssertWithoutInputNode {
	#[instrument(level = "trace", skip_all, name = "volcano::assert::noinput::compile")]
	pub fn new(
		expressions: Vec<Expression>,
		message: Option<String>,
		context: Arc<QueryContext>,
	) -> Result<Self, ValueError> {
		let (checks, unbound) = match bind_checks(expressions, &NO_COLUMNS, &context) {
			Ok(checks) => (checks, None),
			Err(error) => (Vec::new(), Some(error)),
		};
		Ok(Self {
			checks,
			message,
			unbound,
			context,
			done: false,
		})
	}
}

impl QueryNode for AssertWithoutInputNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	#[instrument(level = "trace", skip_all, name = "volcano::assert::noinput::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.done {
			return Ok(None);
		}
		self.done = true;
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		verify(&self.checks, &overlay_row([]), &self.message, &self.context)?;
		Ok(None)
	}
}
