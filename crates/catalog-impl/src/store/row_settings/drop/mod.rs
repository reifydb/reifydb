// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{change::CatalogTrackRowSettingsChangeOperations, storage::StorageId},
	key::row::meta::RowSettingsKey,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_row_settings(txn: &mut AdminTransaction, storage: StorageId) -> Result<(), ValueError> {
		let Some(settings) = Self::find_row_settings(&mut Transaction::Admin(&mut *txn), storage)? else {
			return Ok(());
		};
		txn.remove(vec![(RowSettingsKey::new(storage).into(), None)])?;
		txn.track_row_settings_deleted(storage, settings)?;
		Ok(())
	}
}
