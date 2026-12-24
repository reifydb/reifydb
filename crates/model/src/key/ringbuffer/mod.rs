// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_macro::KeyCodec;
use reifydb_value::value::partition::Partition;

use super::KeyTag;
use crate::{
	interface::catalog::{
		id::{
			buffer::{RingBufferId, SeriesId},
			object::{TableId, ViewId},
		},
		object::ObjectId,
		storage::StorageId,
	},
	key::{
		any::field::{Field, KeyFields, RawEncoding, Width},
		bound::{TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		row::sorted::bound_storage_of,
	},
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RingBuffer)]
pub struct RingBufferKey {
	pub ringbuffer: RingBufferId,
}

impl RingBufferKey {
	pub fn new(ringbuffer: RingBufferId) -> Self {
		Self {
			ringbuffer,
		}
	}

	pub fn encoded(ringbuffer: impl Into<RingBufferId>) -> EncodedKey {
		Self::new(ringbuffer.into()).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RingBufferMetadata)]
pub struct RingBufferMetadataKey {
	pub storage: StorageId,
	pub encoded_partition: Vec<u8>,
}

impl RingBufferMetadataKey {
	pub fn new(storage: impl Into<StorageId>) -> Self {
		Self {
			storage: storage.into(),
			encoded_partition: Vec::new(),
		}
	}

	pub fn encoded(storage: impl Into<StorageId>) -> EncodedKey {
		Self::new(storage).encode()
	}

	pub fn of(storage: impl Into<StorageId>, partition: Option<Partition>) -> Self {
		Self {
			storage: storage.into(),
			encoded_partition: partition.map(|partition| partition.as_bytes().to_vec()).unwrap_or_default(),
		}
	}

	pub fn encoded_of(storage: impl Into<StorageId>, partition: Option<Partition>) -> EncodedKey {
		Self::of(storage, partition).encode()
	}

	pub fn partition(&self) -> Option<Partition> {
		if self.encoded_partition.is_empty() {
			None
		} else {
			Some(Partition::from_encoded(&self.encoded_partition))
		}
	}

	pub fn full_scan_for_storage(storage: impl Into<StorageId>) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, object_fields(ObjectId::from(storage.into())))
	}

	pub fn range_storage_of(range: &EncodedKeyRange) -> Option<StorageId> {
		let (Bound::Included(end) | Bound::Excluded(end)) = &range.end else {
			return None;
		};
		if KeyTag::of(end)? != Self::TAG {
			return None;
		}
		bound_storage_of(&range.start, Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RingBufferEviction)]
pub struct RingBufferEvictionKey {
	pub ringbuffer: RingBufferId,
}

impl RingBufferEvictionKey {
	pub fn new(ringbuffer: RingBufferId) -> Self {
		Self {
			ringbuffer,
		}
	}

	pub fn encoded(ringbuffer: impl Into<RingBufferId>) -> EncodedKey {
		Self::new(ringbuffer.into()).encode()
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = ViewEviction)]
pub struct ViewEvictionKey {
	pub view: ViewId,
}

impl ViewEvictionKey {
	pub fn new(view: ViewId) -> Self {
		Self {
			view,
		}
	}

	pub fn encoded(view: impl Into<ViewId>) -> EncodedKey {
		Self::new(view.into()).encode()
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = TableEviction)]
pub struct TableEvictionKey {
	pub table: TableId,
}

impl TableEvictionKey {
	pub fn new(table: TableId) -> Self {
		Self {
			table,
		}
	}

	pub fn encoded(table: impl Into<TableId>) -> EncodedKey {
		Self::new(table.into()).encode()
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = SeriesEviction)]
pub struct SeriesEvictionKey {
	pub series: SeriesId,
}

impl SeriesEvictionKey {
	pub fn new(series: SeriesId) -> Self {
		Self {
			series,
		}
	}

	pub fn encoded(series: impl Into<SeriesId>) -> EncodedKey {
		Self::new(series.into()).encode()
	}
}

#[cfg(test)]
mod tests;
