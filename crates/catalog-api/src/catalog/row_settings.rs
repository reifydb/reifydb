// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::storage::StorageId, row::RowSettings};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

pub trait RowSettingsCatalog {
	fn find_row_settings(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Option<RowSettings>, ValueError>;

	fn list_row_settings(&self) -> Vec<(StorageId, RowSettings)>;

	fn create_row_settings(
		&self,
		txn: &mut AdminTransaction,
		storage: StorageId,
		settings: &RowSettings,
	) -> Result<(), ValueError>;
}
