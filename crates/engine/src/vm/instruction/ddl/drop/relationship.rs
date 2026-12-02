// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_core::value::batch::single_row;
use reifydb_rql::nodes::drop::DropRelationshipNode;
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::vm::services::Services;

pub(crate) fn drop_relationship(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropRelationshipNode,
) -> Result<RecordBatch, ValueError> {
	let name = plan.name.text().to_string();

	match services.catalog.drop_relationship(txn, plan.namespace, plan.source_table, &name) {
		Ok(()) => single_row([("name", Value::Utf8(name)), ("dropped", Value::Boolean(true))]),
		Err(e) if plan.if_exists && e.0.code == "CA_024" => {
			single_row([("name", Value::Utf8(name)), ("dropped", Value::Boolean(false))])
		}
		Err(e) => Err(e),
	}
}
