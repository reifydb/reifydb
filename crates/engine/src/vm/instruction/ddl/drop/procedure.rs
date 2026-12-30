// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::catalog::procedure_has_live_bindings;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropProcedureNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, return_error, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_procedure(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropProcedureNode,
) -> Result<Variable, ValueError> {
	let Some(procedure_id) = plan.procedure_id else {
		return result_rows(
			&["namespace", "procedure", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.procedure_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let live_bindings = services.catalog.list_bindings_for_procedure(&mut Transaction::Admin(txn), procedure_id)?;
	if !live_bindings.is_empty() {
		let names: Vec<String> = live_bindings.iter().map(|b| b.name.clone()).collect();
		return_error!(procedure_has_live_bindings(
			plan.procedure_name.clone(),
			plan.namespace_name.text(),
			&names
		));
	}

	services.catalog.drop_procedure(txn, procedure_id)?;

	result_rows(
		&["namespace", "procedure", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.procedure_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
