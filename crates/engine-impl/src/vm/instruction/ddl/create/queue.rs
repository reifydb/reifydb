// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::queue::QueueToCreate;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateQueueNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_queue(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateQueueNode,
) -> Result<Variable, ValueError> {
	if let Some(existing) = services.catalog.find_queue_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.def().id(),
		plan.queue.text(),
	)? && plan.if_not_exists
	{
		return result_rows(
			&["id", "namespace", "queue", "created"],
			vec![vec![
				Value::Uint64(existing.id.0),
				Value::Utf8(plan.namespace.name().to_string()),
				Value::Utf8(plan.queue.text().to_string()),
				Value::Bool(false),
			]],
		);
	}

	let result = services.catalog.create_queue(
		txn,
		QueueToCreate {
			name: plan.queue.clone(),
			namespace: plan.namespace.def().id(),
			columns: plan.columns,
			partition_by: plan.partition_by,
			dispatch: plan.dispatch,
			deduplicate: plan.deduplicate,
			done: plan.done,
			retry: plan.retry,
			time: plan.time.clone(),
		},
	)?;

	result_rows(
		&["id", "namespace", "queue", "created"],
		vec![vec![
			Value::Uint64(result.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.queue.text().to_string()),
			Value::Bool(true),
		]],
	)
}
