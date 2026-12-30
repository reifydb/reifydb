// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_model::interface::catalog::{
	change::CatalogTrackConfigChangeOperations,
	config::{Config, ConfigKey},
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::{error::ValueError, value::Value};

use super::CatalogImpl;
use crate::CatalogStore;

impl CatalogImpl {
	pub fn set_config(&self, txn: &mut AdminTransaction, key: ConfigKey, value: Value) -> Result<(), ValueError> {
		let value = key.accept(value).map_err(|e| CatalogError::from((key, e)))?;

		let pre_value = self.cache.get_config(key);
		let pre = Config {
			key,
			value: pre_value,
			value_default: key.value_default(),
			description: key.description(),
			requires_restart: key.requires_restart(),
		};

		CatalogStore::set_config(txn, key, &value)?;

		let post = Config {
			key,
			value: value.clone(),
			value_default: key.value_default(),
			description: key.description(),
			requires_restart: key.requires_restart(),
		};

		txn.track_config_set(pre, post)?;

		Ok(())
	}
}
