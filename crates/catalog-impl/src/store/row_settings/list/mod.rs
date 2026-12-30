// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::storage::StorageId,
	key::{any::TaggedKey, row::meta::RowSettingsKey},
	row::RowSettings,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::decode_row_settings;
use crate::CatalogStore;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowSettingsEntry {
	pub storage: StorageId,
	pub settings: RowSettings,
}

impl CatalogStore {
	#[allow(dead_code)]
	pub fn list_row_settings(rx: &mut Transaction<'_>) -> Result<Vec<RowSettingsEntry>, ValueError> {
		let mut result = Vec::new();

		let stream = rx.range(RowSettingsKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;
			if let TaggedKey::RowSettings(key) = &entry.key
				&& let Some(settings) = decode_row_settings(EncodedCatalogRow::view(&entry.bytes))
			{
				result.push(RowSettingsEntry {
					storage: key.storage,
					settings,
				});
			}
		}

		Ok(result)
	}
}

#[cfg(test)]
pub mod tests;
