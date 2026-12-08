// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::drop::DropQueueNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_queue(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropQueueNode,
) -> Result<Variable, ValueError> {
	let Some(queue_id) = plan.queue_id else {
		return result_rows(
			&["namespace", "queue", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.queue_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_queue(&mut Transaction::Admin(txn), queue_id)?;

	services.catalog.drop_queue(txn, def)?;

	result_rows(
		&["namespace", "queue", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.queue_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
