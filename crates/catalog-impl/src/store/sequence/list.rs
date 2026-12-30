// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::sequence::Sequence;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use system::ids::sequences::ALL;

use crate::{CatalogStore, system};

impl CatalogStore {
	pub(crate) fn list_sequences(rx: &mut Transaction<'_>) -> Result<Vec<Sequence>, ValueError> {
		let mut result = Vec::with_capacity(ALL.len());

		for (seq_id, _) in ALL {
			result.push(CatalogStore::get_sequence(rx, seq_id)?);
		}

		Ok(result)
	}
}
