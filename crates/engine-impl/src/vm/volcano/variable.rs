// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_rql_evaluate::{error::EvaluateError, stack::Variable, tree::row::overlay_row};
use reifydb_rql_expression::reference::VariableExpression;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	value::{Value, value_type::field::FieldType},
};
use tracing::instrument;

use crate::vm::volcano::{
	query::{Next, QueryContext, QueryNode},
	rows::records_rows,
};

pub(crate) struct VariableNode {
	layout: Arc<RowLayout>,
	rows: Arc<Vec<Row>>,
	next: usize,
}

impl VariableNode {
	#[instrument(level = "trace", skip_all, name = "volcano::variable::compile")]
	pub fn new(variable_expr: VariableExpression, context: &QueryContext) -> Result<Self, ValueError> {
		let (layout, rows) = variable_rows(&variable_expr, context)?;
		let node = Self {
			layout,
			rows,
			next: 0,
		};
		Ok(node)
	}
}

fn variable_rows(
	variable_expr: &VariableExpression,
	context: &QueryContext,
) -> Result<(Arc<RowLayout>, Arc<Vec<Row>>), ValueError> {
	let variable_name = variable_expr.name();
	match context.symbols.get(variable_name) {
		Some(Variable::Scalar {
			value,
			field_type,
		}) => scalar_rows(variable_name, value, field_type),
		Some(Variable::Rows {
			layout,
			rows,
		})
		| Some(Variable::ForIterator {
			layout,
			rows,
			..
		}) => share_rows(layout, rows),
		Some(Variable::Closure(_)) => refuse_closure(variable_expr),
		None => refuse_missing(variable_name),
	}
}

fn scalar_rows(
	name: &str,
	value: &Value,
	field_type: &FieldType,
) -> Result<(Arc<RowLayout>, Arc<Vec<Row>>), ValueError> {
	let mut unwrapped = value;
	while let Value::Any(inner) = unwrapped {
		unwrapped = inner;
	}
	if let Value::List(items, _) = unwrapped
		&& items.iter().all(|item| matches!(item, Value::Record(..)))
	{
		let (layout, rows) = records_rows(name, items)?;
		return Ok((Arc::new(layout), Arc::new(rows)));
	}
	let layout = RowLayout::overlay([(name.to_string(), field_type.clone())])?;
	Ok((Arc::new(layout), Arc::new(vec![overlay_row([value.clone()])])))
}

fn share_rows(layout: &Arc<RowLayout>, rows: &Arc<Vec<Row>>) -> Result<(Arc<RowLayout>, Arc<Vec<Row>>), ValueError> {
	Ok((layout.clone(), rows.clone()))
}

fn refuse_closure(variable_expr: &VariableExpression) -> Result<(Arc<RowLayout>, Arc<Vec<Row>>), ValueError> {
	Err(TypeError::Runtime {
		kind: RuntimeErrorKind::VariableIsClosure {
			fragment: variable_expr.fragment.clone(),
		},
		message: format!("Variable '{}' holds a closure and cannot be read as rows", variable_expr.name()),
	}
	.into())
}

fn refuse_missing(name: &str) -> Result<(Arc<RowLayout>, Arc<Vec<Row>>), ValueError> {
	Err(EvaluateError::VariableNotFound {
		name: name.to_string(),
	}
	.into())
}

impl QueryNode for VariableNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::variable::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		let row = self.rows.get(self.next).cloned();
		self.next += row.is_some() as usize;
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("VariableNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
