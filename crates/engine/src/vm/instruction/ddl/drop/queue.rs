// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::kind::CatalogObjectKind;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropQueueNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::{Target, find_connector_dependents, refuse_if_in_use};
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

	let dependents = find_connector_dependents(&services.catalog, txn, |connection| {
		connection.namespace == def.namespace && connection.name == def.name
	})?;
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::Queue,
			namespace: plan.namespace_name.text(),
			name: Some(&plan.queue_name),
			fragment: &plan.queue_name,
		},
		dependents,
	)?;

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
