// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{catalog::ringbuffer::RingBufferToCreate, store::row_settings::create::create_row_settings};
use reifydb_model::{
	interface::catalog::{change::CatalogTrackRingBufferChangeOperations, storage::StorageId},
	row::RowSettings,
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateRingBufferNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::sumtype::expand_sumtype_columns;
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_ringbuffer(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateRingBufferNode,
) -> Result<Variable, ValueError> {
	if let Some(existing) = services.catalog.find_ringbuffer_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.def().id(),
		plan.ringbuffer.text(),
	)? && plan.if_not_exists
	{
		return result_rows(
			&["id", "namespace", "ringbuffer", "created"],
			vec![vec![
				Value::Uint64(existing.id.number()),
				Value::Utf8(plan.namespace.name().to_string()),
				Value::Utf8(plan.ringbuffer.text().to_string()),
				Value::Bool(false),
			]],
		);
	}

	let columns = expand_sumtype_columns(services, txn, plan.columns)?;

	let result = services.catalog.create_ringbuffer(
		txn,
		RingBufferToCreate {
			name: plan.ringbuffer.clone(),
			namespace: plan.namespace.def().id(),
			columns,
			capacity: plan.capacity,
			partition_by: plan.partition_by,
			time: plan.time.clone(),
			durability: plan.durability,
		},
	)?;
	let id = result.id;

	if let Some(ttl) = plan.ttl {
		create_row_settings(
			txn,
			StorageId::RingBuffer(id),
			&RowSettings {
				ttl: Some(ttl),
			},
		)?;
		services.catalog.create_ttl_eviction(txn, StorageId::RingBuffer(id), plan.ttl_eviction)?;
	}

	txn.track_ringbuffer_created(result)?;

	result_rows(
		&["id", "namespace", "ringbuffer", "created"],
		vec![vec![
			Value::Uint64(id.number()),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.ringbuffer.text().to_string()),
			Value::Bool(true),
		]],
	)
}

#[cfg(test)]
pub mod tests;
