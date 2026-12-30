// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::id::{buffer::RingBufferId, index::PrimaryKeyId},
	key::ringbuffer::RingBufferKey,
	return_internal_error,
};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::ringbuffer::shape::ringbuffer};

impl CatalogStore {
	pub(crate) fn set_ringbuffer_primary_key(
		txn: &mut AdminTransaction,
		ringbuffer_id: RingBufferId,
		primary_key_id: PrimaryKeyId,
	) -> Result<(), ValueError> {
		let multi = match txn.get(&[RingBufferKey::new(ringbuffer_id).into()])?.pop().flatten() {
			Some(v) => v,
			None => return_internal_error!(format!(
				"Ring buffer with ID {} not found when setting primary key. This indicates a critical catalog inconsistency.",
				ringbuffer_id.number()
			)),
		};

		let mut updated_row = EncodedCatalogRow::from(multi.bytes.clone()).thaw();
		ringbuffer::set_primary_key(&mut updated_row, primary_key_id.0);

		txn.set(vec![(RingBufferKey::new(ringbuffer_id).into(), updated_row.freeze().into())])?;

		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
