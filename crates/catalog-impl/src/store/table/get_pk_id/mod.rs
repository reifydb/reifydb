// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::id::{index::PrimaryKeyId, object::TableId},
	key::catalog::object::TableKey,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::table::shape::table};

impl CatalogStore {
	pub(crate) fn get_table_pk_id(
		rx: &mut Transaction<'_>,
		table_id: TableId,
	) -> Result<Option<PrimaryKeyId>, ValueError> {
		let multi = match rx.get(&[TableKey::new(table_id).into()])?.pop().flatten() {
			Some(v) => v,
			None => return Ok(None),
		};

		let pk_id = table::get_primary_key(EncodedCatalogRow::view(&multi.bytes));

		if pk_id == 0 {
			Ok(None)
		} else {
			Ok(Some(PrimaryKeyId(pk_id)))
		}
	}
}

#[cfg(test)]
pub mod tests;
