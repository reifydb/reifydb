// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::source::SourceToCreate;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateSourceNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_source(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateSourceNode,
) -> Result<Variable, ValueError> {
	services.catalog.reject_subscription_queue_namespace(plan.target_namespace.id(), &plan.target_name)?;
	let result = services.catalog.create_source(
		txn,
		SourceToCreate {
			name: plan.name.clone(),
			namespace: plan.namespace.id(),
			connector: plan.connector.text().to_string(),
			config: plan
				.config
				.iter()
				.map(|p| (p.key.text().to_string(), p.value.text().to_string()))
				.collect(),
			target_namespace: plan.target_namespace.id(),
			target_name: plan.target_name.text().to_string(),
		},
	)?;

	result_rows(
		&["id", "namespace", "source", "connector", "created"],
		vec![vec![
			Value::Uint64(result.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Utf8(result.connector),
			Value::Bool(true),
		]],
	)
}
