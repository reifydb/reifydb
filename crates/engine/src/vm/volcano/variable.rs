// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::vec::IntoIter;

use arrow_array::RecordBatch;
use reifydb_codec::row::view::Row;
use reifydb_core::{
	expression::reference::VariableExpression,
	value::batch::{
		scalar::{is_scalar, scalar_value},
		try_from_records,
	},
};
use reifydb_evaluate::{error::EvaluateError, stack::Variable};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	value::Value,
};
use tracing::instrument;

use crate::vm::volcano::{
	border::split_batch,
	layout::RowLayout,
	query::{QueryContext, QueryNode},
};

pub(crate) struct VariableNode {
	layout: RowLayout,
	rows: IntoIter<Row>,
}

impl VariableNode {
	#[instrument(level = "trace", skip_all, name = "volcano::variable::compile")]
	pub fn new(variable_expr: VariableExpression, context: &QueryContext) -> Result<Self, ValueError> {
		let (layout, rows) = split_batch(&variable_batch(&variable_expr, context)?)?;
		Ok(Self {
			layout,
			rows: rows.into_iter(),
		})
	}
}

fn variable_batch(variable_expr: &VariableExpression, context: &QueryContext) -> Result<RecordBatch, ValueError> {
	let variable_name = variable_expr.name();
	match context.symbols.get(variable_name) {
		Some(Variable::Columns {
			batch,
		}) if is_scalar(batch) => {
			let mut value = scalar_value(batch)?;
			while let Value::Any(inner) = value {
				value = *inner;
			}
			match value {
				Value::List(items) if items.iter().all(|v| matches!(v, Value::Record(_))) => {
					try_from_records(variable_name, &items)
				}
				_ => Ok(batch.clone()),
			}
		}
		Some(Variable::Columns {
			batch,
		}) => Ok(batch.clone()),
		Some(Variable::ForIterator {
			batch,
			..
		}) => Ok(batch.clone()),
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

impl QueryNode for VariableNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::variable::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Ok(self.rows.next())
	}
}
