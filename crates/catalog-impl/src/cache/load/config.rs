// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::config::ConfigStorageKey;
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::store::config;

pub(crate) fn load_configs(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let version = rx.version();
	let range = ConfigStorageKey::full_scan();
	let stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;
		let Some((key, value)) = config::convert_config(multi) else {
			continue;
		};
		catalog.set_config(key, version, value)?;
	}

	Ok(())
}
