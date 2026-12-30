// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::storage::StorageId, row::RowSettings};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::warn;

use crate::{CatalogStore, catalog::CatalogImpl};

impl CatalogImpl {
	pub fn find_row_settings(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Option<RowSettings>, ValueError> {
		if let Some(settings) = self.cache.find_row_settings_at(storage, txn.version()) {
			return Ok(Some(settings));
		}
		if let Some(settings) = CatalogStore::find_row_settings(txn, storage)? {
			warn!("row settings for {:?} found in storage but not in CatalogCache", storage);
			return Ok(Some(settings));
		}
		Ok(None)
	}

	pub fn list_row_settings(&self) -> Vec<(StorageId, RowSettings)> {
		self.cache
			.row_settings
			.iter()
			.filter_map(|entry| {
				let storage = *entry.key();
				let settings = entry.value().get_latest()?;
				Some((storage, settings))
			})
			.collect()
	}
}
