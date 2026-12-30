// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::{
		id::durability::Durability,
		ringbuffer::{RingBuffer, RingBufferMetadata, decode_ringbuffer_metadata, encode_ringbuffer_metadata},
	},
	key::ringbuffer::RingBufferMetadataKey,
	ring::{RingChange, RingMerged},
};
use reifydb_transaction_api::{
	multi::transaction::write::merge::{Merge, Merged},
	transaction::Transaction,
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn merge_ring_metadata(
		txn: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		changes: Vec<(Option<Partition>, RingChange)>,
	) -> Result<(), ValueError> {
		let capacity = ringbuffer.capacity;
		let volatile = ringbuffer.id.durability() == Durability::Volatile;
		let entries = changes
			.into_iter()
			.map(|(partition, change)| {
				let partitioned = partition.is_some();
				let merge: Merge = Arc::new(move |row: Option<&EncodedBytes>| {
					let newest = row
						.map(|row| decode_ringbuffer_metadata(EncodedPodRow::view(row)))
						.transpose()?
						.or_else(|| {
							(volatile && !partitioned).then(RingBufferMetadata::default)
						});
					Ok(match change.apply(capacity, partitioned, newest) {
						RingMerged::Save(metadata) => {
							Merged::Set(encode_ringbuffer_metadata(&metadata).into_bytes())
						}
						RingMerged::Remove => Merged::Remove,
						RingMerged::Conflict => Merged::Conflict,
					})
				});
				(RingBufferMetadataKey::of(ringbuffer.id, partition).into(), merge)
			})
			.collect();
		txn.merge(entries)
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
