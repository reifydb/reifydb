// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, pod::EncodedPodRow};
use reifydb_core::{
	interface::catalog::{
		id::{buffer::RingBufferId, object::NamespaceId},
		ringbuffer::{PartitionedMetadata, RingBuffer, RingBufferMetadata, decode_ringbuffer_metadata},
		storage::StorageId,
	},
	key::{
		any::TaggedKey,
		namespace::NamespaceRingBufferKey,
		ringbuffer::{RingBufferKey, RingBufferMetadataKey},
	},
	return_internal_error,
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	CatalogStore,
	store::ringbuffer::{
		decode_ringbuffer_time,
		shape::{ringbuffer, ringbuffer_namespace},
	},
};

impl CatalogStore {
	pub(crate) fn find_ringbuffer(
		rx: &mut Transaction<'_>,
		ringbuffer: RingBufferId,
	) -> Result<Option<RingBuffer>, ValueError> {
		let Some(multi) = rx.get(&[RingBufferKey::new(ringbuffer).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::try_from(multi.bytes)?;
		let id = RingBufferId(ringbuffer::get_id(&bytes));
		let namespace = NamespaceId(ringbuffer::get_namespace(&bytes));
		let name = ringbuffer::get_name(&bytes).to_string();
		let capacity = ringbuffer::get_capacity(&bytes);

		let partition_by_str = ringbuffer::get_partition_by(&bytes);
		let partition_by = if partition_by_str.is_empty() {
			vec![]
		} else {
			partition_by_str.split(',').map(|s| s.to_string()).collect()
		};
		Ok(Some(RingBuffer {
			id,
			namespace,
			name,
			capacity,
			columns: Self::list_columns(rx, id)?,
			primary_key: Self::find_primary_key(rx, id)?,
			partition_by,
			time: decode_ringbuffer_time(&bytes),
		}))
	}

	pub(crate) fn find_partition_metadata(
		rx: &mut Transaction<'_>,
		ringbuffer: &RingBuffer,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		let keys: Vec<TaggedKey> = partitions
			.iter()
			.map(|partition| RingBufferMetadataKey::of(ringbuffer.id, partition.clone()).into())
			.collect();
		rx.get(&keys)?
			.into_iter()
			.map(|multi| {
				multi.map(|multi| decode_ringbuffer_metadata(EncodedPodRow::view(&multi.bytes)))
					.transpose()
			})
			.collect()
	}

	pub(crate) fn find_ringbuffer_partition(
		rx: &mut Transaction<'_>,
		storage: StorageId,
		partition: Partition,
	) -> Result<Option<PartitionedMetadata>, ValueError> {
		let key = RingBufferMetadataKey::of(storage, Some(partition.clone())).into();
		let Some(multi) = rx.get(&[key])?.pop().flatten() else {
			return Ok(None);
		};
		Ok(Some(PartitionedMetadata {
			metadata: decode_ringbuffer_metadata(EncodedPodRow::view(&multi.bytes))?,
			partition: Some(partition),
		}))
	}

	pub(crate) fn list_ringbuffer_partitions(
		rx: &mut Transaction<'_>,
		storage: StorageId,
	) -> Result<Vec<PartitionedMetadata>, ValueError> {
		let range = RingBufferMetadataKey::full_scan_for_storage(storage);
		let mut results = Vec::new();
		for entry in rx.range(range, RangeScope::All, 4096)? {
			let multi = entry?;
			let metadata = decode_ringbuffer_metadata(EncodedPodRow::view(&multi.bytes))?;
			let TaggedKey::RingBufferMetadata(key) = multi.key else {
				continue;
			};
			let Some(partition) = key.partition() else {
				return_internal_error!(
					"Ring buffer metadata key for {:?} carries partition bytes that are not a partition hash. This indicates a corrupt metadata key.",
					key.storage
				)
			};
			results.push(PartitionedMetadata {
				metadata,
				partition,
			});
		}
		Ok(results)
	}

	pub(crate) fn find_ringbuffer_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<RingBuffer>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceRingBufferKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_ringbuffer = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let ringbuffer_name = ringbuffer_namespace::get_name(bytes);
			if name == ringbuffer_name {
				found_ringbuffer = Some(RingBufferId(ringbuffer_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(ringbuffer) = found_ringbuffer else {
			return Ok(None);
		};

		Ok(Some(Self::get_ringbuffer(rx, ringbuffer)?))
	}
}

#[cfg(test)]
pub mod tests;
