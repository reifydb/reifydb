// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::internal_error;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::ScalarNode;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, params::Params, value::Value};

use crate::vm::{
	services::Services,
	vm::{
		Vm,
		suspend::{QueryThen, Suspended},
	},
};

impl Vm {
	pub(crate) fn exec_eval_scalar(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &ScalarNode,
		params: &Params,
	) -> Result<Option<Suspended>, ValueError> {
		let Some(scalar) = self.find_stored_scalar(node) else {
			return self.query_scalar(services, tx, node, params).map(Some);
		};
		self.stack.push(scalar);
		Ok(None)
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
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		node: &ScalarNode,
		params: &Params,
	) -> Result<Suspended, ValueError> {
		let node_plan = node.clone();
		let plan = node_plan.into_query_plan();
		let then = match node {
			ScalarNode::Expression(_) => QueryThen::RowScalar,
			_ => QueryThen::Push,
		};
		self.exec_query(services, tx, &plan, params, then)
	}

	pub(crate) fn replace_with_row_scalar(&mut self) -> Result<(), ValueError> {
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
