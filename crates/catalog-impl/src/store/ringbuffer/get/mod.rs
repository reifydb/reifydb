// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::buffer::RingBufferId, ringbuffer::RingBuffer},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_ringbuffer(
		rx: &mut Transaction<'_>,
		ringbuffer: RingBufferId,
	) -> Result<RingBuffer, ValueError> {
		Self::find_ringbuffer(rx, ringbuffer)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Ring buffer with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				ringbuffer
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;
