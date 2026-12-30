// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_catalog_api::catalog::sequence::Sequence;
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	interface::catalog::id::{index::SequenceId, object::NamespaceId},
	key::system::SystemSequenceKey,
	return_internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::sequence::generator::u64::decode, system::ids::sequences::ALL};

impl CatalogStore {
	pub(crate) fn find_sequence(
		rx: &mut Transaction<'_>,
		sequence_id: SequenceId,
	) -> Result<Option<Sequence>, ValueError> {
		let Some((_, name)) = ALL.iter().find(|(id, _)| *id == sequence_id) else {
			return_internal_error!(
				"Sequence with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				sequence_id
			)
		};
		let namespace = NamespaceId::SYSTEM;

		let sequence_key = SystemSequenceKey::encoded(sequence_id);

		let value = match rx
			.single()
			.begin_query(rx.context(), [&sequence_key])?
			.get(from_ref(&sequence_key))?
			.remove(0)
		{
			Some(row) => decode(EncodedPodRow::view(&row.bytes))?,
			None => 0,
		};

		Ok(Some(Sequence {
			id: sequence_id,
			namespace,
			name: name.to_string(),
			value,
		}))
	}
}

#[cfg(test)]
mod tests;
