// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::CommitVersion, interface::catalog::storage::StorageId, row::RowSettings};

use crate::cache::{CatalogCache, MultiVersionRowSettings};

impl CatalogCache {
	pub fn find_row_settings_at(&self, storage: StorageId, version: CommitVersion) -> Option<RowSettings> {
		self.row_settings.get(&storage).and_then(|entry| {
			let multi = entry.value();
			multi.get(version)
		})
	}

	pub fn find_row_settings(&self, storage: StorageId) -> Option<RowSettings> {
		self.row_settings.get(&storage).and_then(|entry| {
			let multi = entry.value();
			multi.get_latest()
		})
	}

	pub fn set_row_settings(&self, storage: StorageId, version: CommitVersion, settings: Option<RowSettings>) {
		let _guard = self.write_lock.lock();
		let multi = self.row_settings.get_or_insert_with(storage, MultiVersionRowSettings::new);

		if let Some(new_settings) = settings {
			multi.value().insert(version, new_settings);
		} else {
			multi.value().remove(version);
		}
	}
}

#[cfg(test)]
pub mod tests;
