// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::kind::CatalogObjectKind;
use reifydb_model::flow::operator::{LookupObject, OperatorDef};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::drop::DropRingBufferNode;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::dependent::{
	Target, find_connector_dependents, find_flow_dependents, find_relationship_dependents, refuse_if_in_use,
};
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
	let mut dependents = find_flow_dependents(&services.catalog, txn, &dags, &flows, |node_type| {
		matches!(node_type, OperatorDef::SourceRingBuffer { ringbuffer, .. } if *ringbuffer == ringbuffer_id)
			|| matches!(node_type, OperatorDef::Lookup { right: LookupObject::RingBuffer(ringbuffer), .. } if *ringbuffer == ringbuffer_id)
	})?;
	dependents.extend(find_relationship_dependents(&services.catalog, txn, |relationship| {
		relationship.joins(ringbuffer_id)
	})?);
	dependents.extend(find_connector_dependents(&services.catalog, txn, |connection| {
		connection.namespace == def.namespace && connection.name == def.name
	})?);
	refuse_if_in_use(
		Target {
			kind: CatalogObjectKind::RingBuffer,
			namespace: plan.namespace_name.text(),
			name: Some(&plan.ringbuffer_name),
			fragment: &plan.ringbuffer_name,
		},
		dependents,
	)?;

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
