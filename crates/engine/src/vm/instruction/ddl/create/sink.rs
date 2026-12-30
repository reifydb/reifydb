// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::sink::SinkToCreate;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateSinkNode;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_sink(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateSinkNode,
) -> Result<Variable, ValueError> {
	services.catalog.reject_subscription_queue_namespace(plan.source_namespace.id(), &plan.source_name)?;
	let result = services.catalog.create_sink(
		txn,
		SinkToCreate {
			name: plan.name.clone(),
			namespace: plan.namespace.id(),
			source_namespace: plan.source_namespace.id(),
			source_name: plan.source_name.text().to_string(),
			connector: plan.connector.text().to_string(),
			config: plan
				.config
				.iter()
				.map(|p| (p.key.text().to_string(), p.value.text().to_string()))
				.collect(),
		},
	)?;

	result_rows(
		&["id", "namespace", "sink", "connector", "created"],
		vec![vec![
			Value::Uint64(result.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Utf8(result.connector),
			Value::Bool(true),
		]],
	)
}
