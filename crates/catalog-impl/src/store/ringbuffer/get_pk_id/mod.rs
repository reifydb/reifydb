// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::id::{buffer::RingBufferId, index::PrimaryKeyId},
	key::ringbuffer::RingBufferKey,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::ringbuffer::shape::ringbuffer};

impl CatalogStore {
	pub(crate) fn get_ringbuffer_pk_id(
		rx: &mut Transaction<'_>,
		ringbuffer_id: RingBufferId,
	) -> Result<Option<PrimaryKeyId>, ValueError> {
		let multi = match rx.get(&[RingBufferKey::new(ringbuffer_id).into()])?.pop().flatten() {
			Some(v) => v,
			None => return Ok(None),
		};

		let pk_id = ringbuffer::get_primary_key(EncodedCatalogRow::view(&multi.bytes));

		if pk_id == 0 {
			Ok(None)
		} else {
			Ok(Some(PrimaryKeyId(pk_id)))
		}
	}
}

#[cfg(test)]
pub mod tests;
