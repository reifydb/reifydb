// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::storage::StorageId, internal, row::RowSettings};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	#[allow(dead_code)]
	pub fn get_row_settings(rx: &mut Transaction<'_>, storage: StorageId) -> Result<RowSettings, ValueError> {
		Self::find_row_settings(rx, storage)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"row settings for storage {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				storage
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;
