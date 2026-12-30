// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::id::{index::PrimaryKeyId, object::TableId},
	key::catalog::object::TableKey,
	return_internal_error,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::table::shape::table};

impl CatalogStore {
	pub(crate) fn set_table_primary_key(
		txn: &mut AdminTransaction,
		table_id: TableId,
		primary_key_id: PrimaryKeyId,
	) -> Result<(), ValueError> {
		Self::write_table_primary_key(txn, table_id, primary_key_id.0)
	}

	pub(crate) fn clear_table_primary_key(txn: &mut AdminTransaction, table_id: TableId) -> Result<(), ValueError> {
		Self::write_table_primary_key(txn, table_id, 0)
	}

	fn write_table_primary_key(
		txn: &mut AdminTransaction,
		table_id: TableId,
		primary_key: u64,
	) -> Result<(), ValueError> {
		let multi = match txn.get(&[TableKey::new(table_id).into()])?.pop().flatten() {
			Some(v) => v,
			None => return_internal_error!(format!(
				"Table with ID {} not found when setting primary key. This indicates a critical catalog inconsistency.",
				table_id.number()
			)),
		};

		let mut updated_row = EncodedCatalogRow::from(multi.bytes.clone()).thaw();
		table::set_primary_key(&mut updated_row, primary_key);

		txn.set(vec![(TableKey::new(table_id).into(), updated_row.freeze().into())])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
