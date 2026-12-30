// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::key::{any::TaggedKey, row::meta::RowSettingsKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use tracing::warn;

use super::CatalogCache;
use crate::store::row_settings::decode_row_settings;

pub(crate) fn load_row_settings(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = RowSettingsKey::full_scan();
	let stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;
		let version = multi.version;

		let TaggedKey::RowSettings(key) = &multi.key else {
			warn!("Failed to decode RowSettingsKey from catalog entry, skipping");
			continue;
		};
		let Some(config) = decode_row_settings(EncodedCatalogRow::view(&multi.bytes)) else {
			warn!(?key.storage, "Failed to decode TTL config from catalog entry, skipping");
			continue;
		};
		catalog.set_row_settings(key.storage, version, Some(config));
	}

	Ok(())
}
