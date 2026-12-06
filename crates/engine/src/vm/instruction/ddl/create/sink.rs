// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_catalog::catalog::sink::SinkToCreate;
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::create::CreateSinkNode;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn create_sink(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateSinkNode,
) -> Result<RecordBatch, ValueError> {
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

	single_row([
		("id", Value::Uint64(result.id.0)),
		("namespace", Value::Utf8(plan.namespace.name().to_string())),
		("sink", Value::Utf8(plan.name.text().to_string())),
		("connector", Value::Utf8(result.connector)),
		("created", Value::Boolean(true)),
	])
}
