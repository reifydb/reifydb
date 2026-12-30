// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::row_settings::RowSettingsCatalog;
use reifydb_model::{interface::catalog::storage::StorageId, row::RowSettings};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{catalog::CatalogImpl, store::row_settings::create::create_row_settings};

impl RowSettingsCatalog for CatalogImpl {
	fn find_row_settings(
		&self,
		txn: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Option<RowSettings>, ValueError> {
		CatalogImpl::find_row_settings(self, txn, storage)
	}

	fn list_row_settings(&self) -> Vec<(StorageId, RowSettings)> {
		CatalogImpl::list_row_settings(self)
	}

	fn create_row_settings(
		&self,
		txn: &mut AdminTransaction,
		storage: StorageId,
		settings: &RowSettings,
	) -> Result<(), ValueError> {
		create_row_settings(txn, storage, settings)
	}
}
