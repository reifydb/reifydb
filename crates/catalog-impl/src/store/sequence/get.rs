// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::sequence::Sequence;
use reifydb_model::{interface::catalog::id::index::SequenceId, internal};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_sequence(rx: &mut Transaction<'_>, sequence_id: SequenceId) -> Result<Sequence, ValueError> {
		CatalogStore::find_sequence(rx, sequence_id)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Sequence with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				sequence_id
			)))
		})
	}
}
