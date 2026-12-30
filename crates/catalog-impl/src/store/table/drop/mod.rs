// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::object::TableId, storage::StorageId},
	key::{catalog::object::TableKey, namespace::NamespaceTableKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::object::drop::{drop_object_catalog_metadata, drop_object_partitions},
};

impl CatalogStore {
	pub(crate) fn drop_table(txn: &mut AdminTransaction, table: TableId) -> Result<(), ValueError> {
		if let Some(table_def) = Self::find_table(&mut Transaction::Admin(&mut *txn), table)? {
			txn.remove(vec![(NamespaceTableKey::new(table_def.namespace, table).into(), None)])?;
		}

		let pk_id = Self::get_table_pk_id(&mut Transaction::Admin(&mut *txn), table)?;
		drop_object_catalog_metadata(txn, StorageId::Table(table), pk_id)?;
		drop_object_partitions(txn, StorageId::Table(table))?;

		txn.remove(vec![(TableKey::new(table).into(), None)])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
