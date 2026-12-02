// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::RingBufferId, object::NamespaceId},
		ringbuffer::RingBuffer,
	},
	key::{any::TaggedKey, ringbuffer::RingBufferKey},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::ringbuffer::{decode_ringbuffer_time, shape::ringbuffer},
};

type RingBufferRow = (RingBufferId, NamespaceId, String, u64, Vec<String>, TimeSource);

impl CatalogStore {
	pub(crate) fn list_ringbuffers(rx: &mut Transaction<'_>) -> Result<Vec<RingBuffer>, ValueError> {
		let mut result = Vec::new();

		let mut ringbuffer_data: Vec<RingBufferRow> = Vec::new();
		{
			let stream = rx.range(RingBufferKey::full_scan(), RangeScope::All, 1024)?;

			for entry in stream {
				let entry = entry?;
				if let TaggedKey::RingBuffer(ringbuffer_key) = &entry.key {
					let ringbuffer_id = ringbuffer_key.ringbuffer;

					let namespace_id = NamespaceId(ringbuffer::get_namespace(
						EncodedCatalogRow::view(&entry.bytes),
					));

					let name =
						ringbuffer::get_name(EncodedCatalogRow::view(&entry.bytes)).to_string();

					let capacity = ringbuffer::get_capacity(EncodedCatalogRow::view(&entry.bytes));

					let partition_by_str =
						ringbuffer::get_partition_by(EncodedCatalogRow::view(&entry.bytes));
					let partition_by = if partition_by_str.is_empty() {
						vec![]
					} else {
						partition_by_str.split(',').map(|s| s.to_string()).collect()
					};

					let time = decode_ringbuffer_time(EncodedCatalogRow::view(&entry.bytes));

					ringbuffer_data.push((
						ringbuffer_id,
						namespace_id,
						name,
						capacity,
						partition_by,
						time,
					));
				}
			}
		}

		for (ringbuffer_id, namespace_id, name, capacity, partition_by, time) in ringbuffer_data {
			let primary_key = Self::find_primary_key(rx, ringbuffer_id)?;
			let columns = Self::list_columns(rx, ringbuffer_id)?;

			let ringbuffer = RingBuffer {
				id: ringbuffer_id,
				namespace: namespace_id,
				name,
				capacity,
				columns,
				primary_key,
				partition_by,
				time,
			};

			result.push(ringbuffer);
		}

		Ok(result)
	}
}

#[cfg(test)]
pub mod tests;
