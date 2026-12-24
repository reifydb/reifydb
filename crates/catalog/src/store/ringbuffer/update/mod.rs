// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::ringbuffer::{RingBuffer, RingBufferMetadata, encode_ringbuffer_metadata},
	key::ringbuffer::RingBufferMetadataKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn save_partition_metadata(
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		entries: &[(Option<Partition>, RingBufferMetadata)],
	) -> Result<(), ValueError> {
		if entries.is_empty() {
			return Ok(());
		}
		txn.set(entries
			.iter()
			.map(|(partition, metadata)| {
				(
					RingBufferMetadataKey::of(ringbuffer.id, partition.clone()).into(),
					encode_ringbuffer_metadata(metadata).into_bytes(),
				)
			})
			.collect())?;
		Ok(())
	}

	pub(crate) fn remove_partition_metadata(
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		partitions: &[Option<Partition>],
	) -> Result<(), ValueError> {
		if partitions.is_empty() {
			return Ok(());
		}
		txn.remove(partitions
			.iter()
			.map(|partition| (RingBufferMetadataKey::of(ringbuffer.id, partition.clone()).into(), None))
			.collect())
	}
}

#[cfg(test)]
pub mod tests;
