// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_compiler::nodes::drop::DropHandlerNode;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_handler(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropHandlerNode,
) -> Result<Variable, ValueError> {
	if plan.procedure_id.is_none() && plan.handler_id.is_none() {
		return result_rows(
			&["namespace", "handler", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.handler_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	}

	if let Some(procedure_id) = plan.procedure_id {
		services.catalog.drop_procedure(txn, procedure_id)?;
	}

	if let Some(handler_id) = plan.handler_id {
		services.catalog.drop_handler(txn, handler_id)?;
	}

	result_rows(
		&["namespace", "handler", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.handler_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
