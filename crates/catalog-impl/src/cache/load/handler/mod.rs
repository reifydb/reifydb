// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::{any::TaggedKey, catalog::handler::HandlerKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::CatalogStore;

pub(crate) fn load_handlers(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let mut entries = Vec::new();
	{
		let stream = rx.range(HandlerKey::full_scan(), RangeScope::All, 1024)?;
		for entry in stream {
			let entry = entry?;
			let version = entry.version;
			if let TaggedKey::Handler(k) = &entry.key {
				entries.push((k.handler, version));
			}
		}
	}

	for (id, version) in entries {
		if let Some(handler) = CatalogStore::find_handler(rx, id)? {
			catalog.set_handler(id, version, Some(handler));
		}
	}

	Ok(())
}

#[cfg(test)]
mod tests;
