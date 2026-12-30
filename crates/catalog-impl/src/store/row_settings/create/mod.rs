// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{change::CatalogTrackRowSettingsChangeOperations, storage::StorageId},
	key::row::meta::RowSettingsKey,
	row::RowSettings,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use super::encode_row_settings;

pub fn create_row_settings(
	txn: &mut AdminTransaction,
	storage: StorageId,
	settings: &RowSettings,
) -> Result<(), ValueError> {
	let value = encode_row_settings(settings);
	txn.set(vec![(RowSettingsKey::new(storage).into(), value.into())])?;
	txn.track_row_settings_created(storage, settings.clone())?;
	Ok(())
}

#[cfg(test)]
pub mod tests;
