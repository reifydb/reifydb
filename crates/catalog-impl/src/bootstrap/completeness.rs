// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::table::TableToCreate;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::id::{
		column::ColumnId,
		durability::Durability,
		object::{NamespaceId, TableId},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::value_type::ValueType};
use tracing::info;

use super::{ensure_namespace, table_col};
use crate::{cache::CatalogCache, catalog::CatalogImpl};

pub fn bootstrap_completeness(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	let ns = ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_SOURCE,
		"system::source",
		"source",
		NamespaceId::SYSTEM,
	)?;

	if let Some(table) = catalog_api.find_table_by_name(&mut Transaction::Admin(&mut *admin), ns, "completeness")? {
		if catalog_api.find_primary_key(&mut Transaction::Admin(&mut *admin), table.id)?.is_none() {
			panic!(
				"system::source::completeness has no primary key on object_id; this store predates it, wipe the data dir"
			);
		}
	} else {
		catalog_api.create_table_with_id(
			&mut *admin,
			TableId::SOURCE_COMPLETENESS,
			TableToCreate {
				name: Fragment::internal("completeness"),
				namespace: ns,
				columns: vec![
					table_col("object_id", ValueType::Uint64),
					table_col("complete_through", ValueType::DateTime),
				],
				primary_key_columns: Some(vec!["object_id".to_string()]),
				partition_by: vec![],
				time: TimeSource::Processing,
				durability: Durability::Persistent,
			},
			&ColumnId::SOURCE_COMPLETENESS_COLUMNS,
		)?;
		info!("Created system::source::completeness table");
	}

	Ok(())
}
