// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_catalog_impl::store::config::convert_config;
use reifydb_model::{common::CommitVersion, interface::catalog::config::ConfigKey, key::config::ConfigStorageKey};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::{MultiVersionScope, store::CommitStore};
use reifydb_store_multi::{
	store::multi::{keys::Keys, scan_tiers_latest},
	tier::persistent::MultiPersistentTier,
};
use reifydb_value::{error::ValueError, value::Value};
use tracing::warn;

pub(crate) fn read_configs(
	ctx: &TransactionContext,
	buffer: Option<&CommitStore>,
	persistent: Option<&MultiPersistentTier>,
	keys: &[ConfigKey],
) -> Result<HashMap<ConfigKey, Value>, ValueError> {
	let mut found: HashMap<ConfigKey, Value> = HashMap::new();

	let range = ConfigStorageKey::full_scan();
	let batch = scan_tiers_latest(
		ctx,
		buffer,
		persistent,
		range.encode(),
		MultiVersionScope::AsOf {
			read: CommitVersion(u64::MAX),
		},
		Keys::new(1024),
	)?;

	for multi in batch.items {
		let Some((key, value)) = convert_config(multi) else {
			continue;
		};
		if !keys.contains(&key) {
			continue;
		}
		match key.accept(value) {
			Ok(canonical) => {
				found.insert(key, canonical);
			}
			Err(e) => {
				warn!("ignoring invalid persisted value for {key}: {e}; falling back to default");
			}
		}
	}

	let mut out: HashMap<ConfigKey, Value> = HashMap::with_capacity(keys.len());
	for key in keys {
		let value = found.remove(key).unwrap_or_else(|| key.value_default());
		out.insert(*key, value);
	}
	Ok(out)
}

#[cfg(test)]
mod tests;
