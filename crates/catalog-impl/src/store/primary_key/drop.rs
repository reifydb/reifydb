// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		change::CatalogTrackPrimaryKeyChangeOperations, id::object::TableId, key::PrimaryKey, object::ObjectId,
	},
	key::catalog::index::PrimaryKeyKey,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_table_primary_key(
		txn: &mut AdminTransaction,
		table: TableId,
		primary_key: PrimaryKey,
	) -> Result<(), ValueError> {
		Self::clear_table_primary_key(txn, table)?;
		txn.remove(vec![(PrimaryKeyKey::new(primary_key.id).into(), None)])?;
		txn.track_primary_key_deleted(ObjectId::Table(table), primary_key)
	}
}
