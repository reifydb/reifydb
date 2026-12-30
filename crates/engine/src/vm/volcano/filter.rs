// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::{RowLayout, names::NameLookup},
	view::Row,
};
use reifydb_model::{error::diagnostic::query::condition_not_boolean, interface::resolved::object::ResolvedObject};
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_rql_expression::Expression;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment, value::Value};
use tracing::instrument;

use crate::vm::volcano::{
	compile::Mode,
	map::resolve_enums,
	query::{Next, QueryContext, QueryNode, eval_context_from_query, pull},
	udf::UdfEvalNode,
};

struct Condition {
	expr: RowExpr,
	fragment: Fragment,
}

pub(crate) struct FilterNode {
	input: Box<dyn QueryNode>,
	conditions: Vec<Condition>,
	unbound: Option<ValueError>,
	context: Arc<QueryContext>,
	layout: RowLayout,
}

impl FilterNode {
	pub fn new(
		input: Box<dyn QueryNode>,
		expressions: Vec<Expression>,
		operator: &'static str,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
		mode: Mode<'_>,
	) -> Result<Self, ValueError> {
		Self::with_source(input, expressions, None, operator, context, rx, mode)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::filter::compile")]
	pub fn with_source(
		input: Box<dyn QueryNode>,
		mut expressions: Vec<Expression>,
		source: Option<ResolvedObject>,
		_operator: &'static str,
		context: Arc<QueryContext>,
		rx: &mut Transaction<'_>,
		mode: Mode<'_>,
	) -> Result<Self, ValueError> {
		resolve_enums(&mut expressions, source.as_ref(), &context, rx)?;
		let (input, expressions, udf_names) =
			UdfEvalNode::wrap_if_needed(input, &expressions, &context, rx, mode)?;
		let session = eval_context_from_query(&context);
		let bind_ctx = session.with_eval_empty();
		let (conditions, unbound) = match expressions
			.iter()
			.map(|expression| {
				Ok(Condition {
					expr: RowExpr::bind(expression, input.layout(), &bind_ctx)?,
					fragment: expression.full_fragment_owned(),
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()
		{
			Ok(conditions) => (conditions, None),
			Err(error) => (Vec::new(), Some(error)),
		};
		let udf_names = NameLookup::new(udf_names.iter().map(String::as_str));
		let layout = RowLayout::new(
			input.layout()
				.columns()
				.iter()
				.filter(|column| column.name.starts_with('#') || !udf_names.contains(&column.name))
				.cloned()
				.collect(),
		);
		Ok(Self {
			input,
			conditions,
			unbound,
			context,
			layout,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::filter::eval")]
	fn keeps(&self, row: &Row) -> Result<bool, ValueError> {
		for condition in &self.conditions {
			match condition.expr.eval(row, &self.context.statement)? {
				Value::Bool(true) => {}
				Value::Bool(false)
				| Value::None {
					..
				} => return Ok(false),
				other => {
					return Err(error!(condition_not_boolean(
						condition.fragment.clone(),
						other.get_type()
					)));
				}
			}
		}
		Ok(true)
	}
}

impl QueryNode for FilterNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::filter::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		while let Some(row) = pull!(self.input.next(rx, ctx)) {
			if let Some(error) = self.unbound.take() {
				return Err(error);
			}
			if self.keeps(&row)? {
				return Ok(Next::Row(row));
			}
		}
		Ok(Next::Done)
	}

	fn describe(&self) -> (&'static str, String) {
		("FilterNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}
