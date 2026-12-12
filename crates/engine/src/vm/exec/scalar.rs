// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::internal_error;
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::ScalarNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, params::Params, value::Value};

use crate::vm::{services::Services, vm::Vm};

impl<'a> Vm<'a> {
	pub(crate) fn exec_eval_scalar(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &ScalarNode,
		params: &Params,
	) -> Result<(), ValueError> {
		if let ScalarNode::Variable(variable) = node
			&& let Some(
				scalar @ Variable::Scalar {
					value,
					..
				},
			) = self.symbols.get(variable.variable_expr.name())
			&& !is_record_list(value)
		{
			let scalar = scalar.clone();
			self.stack.push(scalar);
			return Ok(());
		}
		self.exec_query(services, tx, &node.clone().into_query_plan(), params)?;
		if let ScalarNode::Expression(_) = node {
			let answered = self.stack.pop()?;
			self.stack.push(row_scalar(answered)?);
		}
		Ok(())
	}
}

fn is_record_list(value: &Value) -> bool {
	let mut value = value;
	while let Value::Any(inner) = value {
		value = inner;
	}
	matches!(value, Value::List(items, _) if items.iter().all(|item| matches!(item, Value::Record(..))))
}

fn row_scalar(answered: Variable) -> Result<Variable, ValueError> {
	let Some((layout, rows)) = answered.as_rows() else {
		return Err(internal_error!("a scalar expression must answer rows"));
	};
	let users: Vec<_> = layout.user_columns().collect();
	let scalar = match (users.as_slice(), rows.as_slice()) {
		([column], [row]) => Some(Variable::typed_scalar(row.value(column.slot), column.field_type.clone())),
		_ => None,
	};
	Ok(scalar.unwrap_or(answered))
}
