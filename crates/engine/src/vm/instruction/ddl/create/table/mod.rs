// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{catalog::table::TableToCreate, store::row_settings::create::create_row_settings};
use reifydb_model::{
	interface::catalog::{change::CatalogTrackTableChangeOperations, storage::StorageId},
	row::RowSettings,
};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::CreateTableNode;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::Value};

use super::sumtype::expand_sumtype_columns;
use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) fn create_table(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateTableNode,
) -> Result<Variable, ValueError> {
	if let Some(existing) = services.catalog.find_table_by_name(
		&mut Transaction::Admin(txn),
		plan.namespace.def().id(),
		plan.table.text(),
	)? && plan.if_not_exists
	{
		return result_rows(
			&["id", "namespace", "table", "created"],
			vec![vec![
				Value::Uint64(existing.id.number()),
				Value::Utf8(plan.namespace.name().to_string()),
				Value::Utf8(plan.table.text().to_string()),
				Value::Bool(false),
			]],
		);
	}

	let columns = expand_sumtype_columns(services, txn, plan.columns)?;

	let table = services.catalog.create_table(
		txn,
		TableToCreate {
			name: plan.table.clone(),
			namespace: plan.namespace.def().id(),
			columns,
			primary_key_columns: None,
			partition_by: plan.partition_by.clone(),
			time: plan.time.clone(),
			durability: plan.durability,
		},
	)?;
	if let Some(ttl) = plan.ttl {
		create_row_settings(
			txn,
			StorageId::Table(table.id),
			&RowSettings {
				ttl: Some(ttl),
			},
		)?;
		services.catalog.create_ttl_eviction(txn, StorageId::Table(table.id), plan.ttl_eviction)?;
	}

	txn.track_table_created(table.clone())?;

	result_rows(
		&["id", "namespace", "table", "created"],
		vec![vec![
			Value::Uint64(table.id.number()),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.table.text().to_string()),
			Value::Bool(true),
		]],
	)
}

#[cfg(test)]
pub mod tests;
