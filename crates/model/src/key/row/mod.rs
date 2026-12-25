// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::Bound;

use reifydb_codec::key::{
	deserializer::KeyDeserializer,
	encoded::{EncodedKey, EncodedKeyRange},
	serializer::KeySerializer,
};
use reifydb_macro::KeyCodec;
use reifydb_value::value::row_number::RowNumber;

use super::{KeyRangeCodec, KeyTag};
use crate::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		any::{
			TaggedKey,
			field::{Field, KeyFields, Width},
		},
		bound::{TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		typed::{BoundedKey, DenseKey, direction::Desc},
	},
	metrics::heap::HeapSize,
};
pub mod keys;
pub mod meta;
pub mod partitioned;
pub mod sorted;

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Row)]
pub struct RowKey {
	pub storage: StorageId,
	pub row: RowNumber,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RowKeyRange {
	pub storage: StorageId,
}

impl RowKeyRange {
	fn decode_key(key: &EncodedKey) -> Option<Self> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());

		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != Self::TAG {
			return None;
		}

		let storage = StorageId::from_object(de.read_object_id().ok()?)?;

		Some(RowKeyRange {
			storage,
		})
	}

	pub fn storage_scan(storage: StorageId) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, object_fields(ObjectId::from(storage)))
	}

	pub fn scan_range(storage: StorageId, last: Option<&TaggedKey>) -> TaggedKeyBoundRange {
		Self::storage_scan(storage).resume_after(last)
	}

	pub fn scan_range_rev(storage: StorageId, last: Option<&TaggedKey>) -> TaggedKeyBoundRange {
		Self::storage_scan(storage).resume_before(last)
	}
}

impl KeyRangeCodec for RowKeyRange {
	const TAG: KeyTag = KeyTag::Row;

	fn start(&self) -> Option<EncodedKey> {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer.extend_u8(Self::TAG as u8).extend_object_id(self.storage);
		Some(serializer.to_encoded_key())
	}

	fn end(&self) -> Option<EncodedKey> {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer.extend_u8(Self::TAG as u8).extend_object_id(ObjectId::from(self.storage).prev());
		Some(serializer.to_encoded_key())
	}

	fn decode(range: &EncodedKeyRange) -> (Option<Self>, Option<Self>)
	where
		Self: Sized,
	{
		let start_key = match &range.start {
			Bound::Included(key) | Bound::Excluded(key) => Self::decode_key(key),
			Bound::Unbounded => None,
		};

		let end_key = match &range.end {
			Bound::Included(key) | Bound::Excluded(key) => Self::decode_key(key),
			Bound::Unbounded => None,
		};

		(start_key, end_key)
	}
}

impl RowKey {
	pub fn new(storage: impl Into<StorageId>, row: impl Into<RowNumber>) -> Self {
		Self {
			storage: storage.into(),
			row: row.into(),
		}
	}

	pub fn encoded(storage: impl Into<StorageId>, row: impl Into<RowNumber>) -> EncodedKey {
		Self {
			storage: storage.into(),
			row: row.into(),
		}
		.encode()
	}

	pub fn full_scan(storage: impl Into<StorageId>) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, object_fields(ObjectId::from(storage.into())))
	}

	pub fn storage_start(storage: impl Into<StorageId>) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer.extend_u8(RowKey::TAG as u8).extend_object_id(storage.into());
		serializer.to_encoded_key()
	}

	pub fn storage_end(storage: impl Into<StorageId>) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer.extend_u8(RowKey::TAG as u8).extend_object_id(ObjectId::from(storage.into()).prev());
		serializer.to_encoded_key()
	}
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorageRowKey(pub Desc<RowNumber>);

impl From<RowKey> for StorageRowKey {
	fn from(key: RowKey) -> Self {
		StorageRowKey::new(key.row)
	}
}

impl StorageRowKey {
	pub fn new(row: RowNumber) -> Self {
		StorageRowKey(Desc(row))
	}

	pub fn row(self) -> RowNumber {
		self.0.0
	}

	pub fn with_storage(self, storage: StorageId) -> RowKey {
		RowKey {
			storage,
			row: self.row(),
		}
	}
}

impl HeapSize for StorageRowKey {
	fn heap_size(&self) -> usize {
		0
	}
}

impl BoundedKey for StorageRowKey {
	fn low() -> Self {
		StorageRowKey(<Desc<RowNumber> as BoundedKey>::low())
	}
}

impl DenseKey for StorageRowKey {
	fn successor(&self) -> Option<Self> {
		self.0.successor().map(StorageRowKey)
	}
}

#[cfg(test)]
mod tests;
