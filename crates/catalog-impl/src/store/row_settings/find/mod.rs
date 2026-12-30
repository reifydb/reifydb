// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{interface::catalog::storage::StorageId, key::row::meta::RowSettingsKey, row::RowSettings};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use super::decode_row_settings;
use crate::CatalogStore;

impl CatalogStore {
	pub fn find_row_settings(
		rx: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Option<RowSettings>, ValueError> {
		let value = rx.get(&[RowSettingsKey::new(storage).into()])?.pop().flatten();
		Ok(value.and_then(|v| decode_row_settings(EncodedCatalogRow::view(&v.bytes))))
	}
}

#[cfg(test)]
pub mod tests;
