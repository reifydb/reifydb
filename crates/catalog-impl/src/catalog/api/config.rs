// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::config::ConfigCatalog;
use reifydb_model::interface::catalog::config::ConfigKey;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use crate::catalog::CatalogImpl;

impl ConfigCatalog for CatalogImpl {
	fn set_config(&self, txn: &mut AdminTransaction, key: ConfigKey, value: Value) -> Result<(), ValueError> {
		CatalogImpl::set_config(self, txn, key, value)
	}
}
