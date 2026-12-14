// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::internal_error;
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::ScalarNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, params::Params, value::Value};

use crate::vm::{exec::call::CallContext, services::Services, vm::Vm};

impl<'a> Vm<'a> {
	pub(crate) fn exec_eval_scalar(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &ScalarNode,
		params: &Params,
	) -> Result<(), ValueError> {
		let context = CallContext {
			services,
			tx,
		};
		let Some(scalar) = self.find_stored_scalar(node) else {
			return self.query_scalar(context, node, params);
		};
		self.stack.push(scalar);
		Ok(())
	}

	fn find_stored_scalar(&self, node: &ScalarNode) -> Option<Variable> {
		let ScalarNode::Variable(variable) = node else {
			return None;
		};
		let scalar = self.symbols.get(variable.variable_expr.name())?;
		let (value, _) = scalar.as_scalar()?;
		if is_record_list(value) {
			return None;
		}
		Some(scalar.clone())
	}

	fn query_scalar(
		&mut self,
		context: CallContext<'_, '_>,
		node: &ScalarNode,
		params: &Params,
	) -> Result<(), ValueError> {
		let node_plan = node.clone();
		let plan = node_plan.into_query_plan();
		self.exec_query(context.services, context.tx, &plan, params)?;
		match node {
			ScalarNode::Expression(_) => self.replace_with_row_scalar(),
			_ => Ok(()),
		}
	}

	fn replace_with_row_scalar(&mut self) -> Result<(), ValueError> {
		let answered = self.stack.pop()?;
		let scalar = row_scalar(answered)?;
		self.stack.push(scalar);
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
