// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::binding::BindingToCreate;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateBindingNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_binding(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateBindingNode,
) -> Result<Variable, ValueError> {
	let binding = services.catalog.create_binding(
		txn,
		BindingToCreate {
			namespace: plan.namespace.id(),
			name: plan.name.text().to_string(),
			procedure: plan.procedure_id,
			protocol: plan.protocol.clone(),
			format: plan.format,
		},
	)?;

	result_rows(
		&["id", "namespace", "binding", "protocol", "format", "created"],
		vec![vec![
			Value::Uint64(binding.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Utf8(binding.protocol.protocol_str().to_string()),
			Value::Utf8(binding.format.as_str().to_string()),
			Value::Bool(true),
		]],
	)
}
