// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{expression::reference::VariableExpression, value::batch::try_from_records};
use reifydb_evaluate::{error::EvaluateError, stack::Variable, tree::row::overlay_row};
use reifydb_routine_abi::value_call::split_batch;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	value::{Value, value_type::field::FieldType},
};
use tracing::instrument;

use crate::vm::volcano::query::{QueryContext, QueryNode};

pub(crate) struct VariableNode {
	layout: Arc<RowLayout>,
	rows: Arc<Vec<Row>>,
	next: usize,
}

impl VariableNode {
	#[instrument(level = "trace", skip_all, name = "volcano::variable::compile")]
	pub fn new(variable_expr: VariableExpression, context: &QueryContext) -> Result<Self, ValueError> {
		let (layout, rows) = variable_rows(&variable_expr, context)?;
		Ok(Self {
			layout,
			rows,
			next: 0,
		})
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
		}) => Ok((layout.clone(), rows.clone())),
		Some(Variable::Closure(_)) => Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsClosure {
				fragment: variable_expr.fragment.clone(),
			},
			message: format!("Variable '{}' holds a closure and cannot be read as rows", variable_name),
		}
		.into()),
		None => Err(EvaluateError::VariableNotFound {
			name: variable_name.to_string(),
		}
		.into()),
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
	if let Value::List(items) = unwrapped
		&& items.iter().all(|item| matches!(item, Value::Record(_)))
	{
		let (layout, rows) = split_batch(&try_from_records(name, items)?)?;
		return Ok((Arc::new(layout), Arc::new(rows)));
	}
	let layout = RowLayout::overlay([(name.to_string(), field_type.clone())])?;
	Ok((Arc::new(layout), Arc::new(vec![overlay_row([value.clone()])])))
}

impl QueryNode for VariableNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::variable::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		let row = self.rows.get(self.next).cloned();
		self.next += row.is_some() as usize;
		Ok(row)
	}
}
