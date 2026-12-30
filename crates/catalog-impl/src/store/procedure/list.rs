// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::procedure::Procedure,
	key::{any::TaggedKey, procedure::ProcedureKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn list_procedures_all(rx: &mut Transaction<'_>) -> Result<Vec<Procedure>, ValueError> {
		let mut ids = Vec::new();
		{
			let stream = rx.range(ProcedureKey::full_scan(), RangeScope::All, 1024)?;
			for entry in stream {
				let entry = entry?;
				if let TaggedKey::Procedure(k) = &entry.key {
					ids.push(k.procedure);
				}
			}
		}
		let mut out = Vec::with_capacity(ids.len());
		for id in ids {
			if let Some(p) = Self::find_procedure(rx, id)? {
				out.push(p);
			}
		}
		Ok(out)
	}
}
