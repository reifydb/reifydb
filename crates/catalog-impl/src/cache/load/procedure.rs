// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::{any::TaggedKey, procedure::ProcedureKey};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::CatalogStore;

pub(crate) fn load_procedures(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let mut entries = Vec::new();
	{
		let stream = rx.range(ProcedureKey::full_scan(), RangeScope::All, 1024)?;
		for entry in stream {
			let entry = entry?;
			let version = entry.version;
			if let TaggedKey::Procedure(k) = &entry.key {
				entries.push((k.procedure, version));
			}
		}
	}

	for (id, version) in entries {
		if let Some(procedure) = CatalogStore::find_procedure(rx, id)? {
			catalog.set_procedure(id, version, Some(procedure));
		}
	}

	Ok(())
}
