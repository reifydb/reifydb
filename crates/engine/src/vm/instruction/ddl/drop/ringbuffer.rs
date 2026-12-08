// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_core::flow::operator::{LookupObject, OperatorDef};
use reifydb_evaluate::stack::Variable;
use reifydb_rql::nodes::drop::DropRingBufferNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::find_flow_dependents;
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn drop_ringbuffer(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: DropRingBufferNode,
) -> Result<Variable, ValueError> {
	let Some(ringbuffer_id) = plan.ringbuffer_id else {
		return result_rows(
			&["namespace", "ringbuffer", "dropped"],
			vec![vec![
				Value::Utf8(plan.namespace_name.text().to_string()),
				Value::Utf8(plan.ringbuffer_name.text().to_string()),
				Value::Bool(false),
			]],
		);
	};

	let def = services.catalog.get_ringbuffer(&mut Transaction::Admin(txn), ringbuffer_id)?;

	let dags = services.catalog.list_flow_dags_asc(&mut Transaction::Admin(txn))?;
	let flows = services.catalog.list_flows_all(&mut Transaction::Admin(txn))?;
	let dependents = find_flow_dependents(&services.catalog, txn, &dags, &flows, |node_type| {
		matches!(node_type, OperatorDef::SourceRingBuffer { ringbuffer, .. } if *ringbuffer == ringbuffer_id)
			|| matches!(node_type, OperatorDef::Lookup { right: LookupObject::RingBuffer(ringbuffer), .. } if *ringbuffer == ringbuffer_id)
	})?;
	if !dependents.is_empty() {
		let dependents_str = dependents.join(", ");
		return Err(CatalogError::InUse {
			kind: CatalogObjectKind::RingBuffer,
			namespace: plan.namespace_name.text().to_string(),
			name: Some(plan.ringbuffer_name.text().to_string()),
			dependents: dependents_str,
			fragment: plan.ringbuffer_name.clone(),
		}
		.into());
	}

	services.catalog.drop_ringbuffer(txn, def)?;

	result_rows(
		&["namespace", "ringbuffer", "dropped"],
		vec![vec![
			Value::Utf8(plan.namespace_name.text().to_string()),
			Value::Utf8(plan.ringbuffer_name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
