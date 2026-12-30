// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_engine_api::error::EngineError;
use reifydb_rql_evaluate::tree::row::{RowExpr, overlay_row};
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};
use tracing::instrument;

use crate::vm::volcano::{
	layout::NO_COLUMNS,
	query::{Next, QueryContext, QueryNode, eval_context_from_query, pull},
};

struct Check {
	expression: Expression,
	expr: RowExpr,
}

impl Check {
	fn failure(&self, message: String) -> ValueError {
		EngineError::AssertionFailed {
			fragment: self.expression.full_fragment_owned(),
			message,
			expression: Some(display_label(&self.expression).text().to_string()),
		}
		.into()
	}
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
		let check = Check {
			expression,
			expr,
		};
		let is_boolean = check.expr.field_type()?.value_type == ValueType::Bool;
		if !is_boolean {
			return Err(check.failure("assert expression must evaluate to a boolean".to_string()));
		}
		checks.push(check);
	}
	Ok(checks)
}

fn split_bound(bound: Result<Vec<Check>, ValueError>) -> (Vec<Check>, Option<ValueError>) {
	match bound {
		Ok(checks) => (checks, None),
		Err(error) => (Vec::new(), Some(error)),
	}
}

#[instrument(level = "trace", skip_all, name = "volcano::assert::verify")]
fn verify(checks: &[Check], row: &Row, message: &Option<String>, context: &QueryContext) -> Result<(), ValueError> {
	for check in checks {
		match check.expr.eval(row, &context.statement)? {
			Value::Bool(true) => {}
			Value::Bool(false)
			| Value::None {
				..
			} => return Err(check.failure(message.clone().unwrap_or_default())),
			_ => {
				return Err(check.failure("assert expression must evaluate to a boolean".to_string()));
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
		let layout = input.layout();
		let bound = bind_checks(expressions, layout, &context);
		let (checks, unbound) = split_bound(bound);
		let node = Self {
			input,
			checks,
			message,
			unbound,
			context,
		};
		Ok(node)
	}
}

impl QueryNode for AssertNode {
	fn layout(&self) -> &RowLayout {
		self.input.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::assert::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let Some(row) = pull!(self.input.next(rx, ctx)) else {
			return Ok(Next::Done);
		};
		verify(&self.checks, &row, &self.message, &self.context)?;
		let verified = Some(row);
		Ok(verified.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("AssertNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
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
		let bound = bind_checks(expressions, &NO_COLUMNS, &context);
		let (checks, unbound) = split_bound(bound);
		let node = Self {
			checks,
			message,
			unbound,
			context,
			done: false,
		};
		Ok(node)
	}
}

impl QueryNode for AssertWithoutInputNode {
	fn layout(&self) -> &RowLayout {
		&NO_COLUMNS
	}

	#[instrument(level = "trace", skip_all, name = "volcano::assert::noinput::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.done {
			return Ok(Next::Done);
		}
		self.done = true;
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		let row = empty_row();
		verify(&self.checks, &row, &self.message, &self.context)?;
		Ok(Next::Done)
	}

	fn describe(&self) -> (&'static str, String) {
		("AssertWithoutInputNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

fn empty_row() -> Row {
	overlay_row([])
}
