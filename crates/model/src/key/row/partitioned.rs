// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::Bound;

use reifydb_codec::key::{
	deserializer::KeyDeserializer,
	encoded::{EncodedKey, EncodedKeyRange},
	serializer::KeySerializer,
};
use reifydb_macro::KeyCodec;
use reifydb_value::value::{
	partition::{Partition, PartitionSpan},
	row_number::RowNumber,
};

use crate::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		KeyRangeCodec,
		any::{
			TaggedKey,
			field::{Field, KeyFields, Width},
		},
		bound::{TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		partition::partition_field,
		tag::KeyTag,
		typed::{
			BoundedKey, DenseKey,
			direction::{Asc, Desc},
		},
	},
	metrics::heap::HeapSize,
};

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = PartitionedRow)]
pub struct PartitionedRowKey {
	pub storage: StorageId,
	pub partition: Partition,
	pub row: RowNumber,
}

impl PartitionedRowKey {
	pub fn new(storage: impl Into<StorageId>, partition: Partition, row: RowNumber) -> Self {
		Self {
			storage: storage.into(),
			partition,
			row,
		}
	}

	pub fn encoded(storage: impl Into<StorageId>, partition: Partition, row: RowNumber) -> EncodedKey {
		Self::new(storage, partition, row).encode()
	}

	pub fn storage_start(storage: impl Into<StorageId>) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer.extend_u8(PartitionedRowKey::TAG as u8).extend_object_id(storage.into());
		serializer.to_encoded_key()
	}

	pub fn storage_end(storage: impl Into<StorageId>) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer
			.extend_u8(PartitionedRowKey::TAG as u8)
			.extend_object_id(ObjectId::from(storage.into()).prev());
		serializer.to_encoded_key()
	}

	pub fn storage_of(key: &EncodedKey) -> Option<StorageId> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());
		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != Self::TAG {
			return None;
		}
		StorageId::from_object(de.read_object_id().ok()?)
	}

	pub fn full_scan(storage: impl Into<StorageId>) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, object_fields(ObjectId::from(storage.into())))
	}

	pub fn scan_range(storage: impl Into<StorageId>, last: Option<&TaggedKey>) -> TaggedKeyBoundRange {
		Self::full_scan(storage).resume_after(last)
	}

	pub fn partition_range(storage: impl Into<StorageId>, partition: Partition) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			Self::TAG,
			object_fields(ObjectId::from(storage.into()))
				.into_iter()
				.chain([partition_field(&partition)])
				.collect::<Vec<_>>(),
		)
	}

	pub fn partition_scan_range(
		storage: impl Into<StorageId>,
		partition: Partition,
		last: Option<&TaggedKey>,
	) -> TaggedKeyBoundRange {
		Self::partition_range(storage, partition).resume_after(last)
	}
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StoragePartitionedRowKey {
	pub partition: Asc<Partition>,
	pub row: Desc<RowNumber>,
}

impl StoragePartitionedRowKey {
	pub fn new(partition: Partition, row: RowNumber) -> Self {
		Self {
			partition: Asc(partition),
			row: Desc(row),
		}
	}

	pub fn partition(&self) -> Partition {
		self.partition.0.clone()
	}

	pub fn row(&self) -> RowNumber {
		self.row.0
	}

	pub fn span_bounds(span: &PartitionSpan) -> (Bound<Self>, Bound<Self>) {
		let start = Bound::Included(Self::new(span.start.clone(), RowNumber(u64::MAX)));
		let end = match &span.end {
			Some(end) => Bound::Excluded(Self::new(end.clone(), RowNumber(u64::MAX))),
			None => Bound::Unbounded,
		};
		(start, end)
	}
}

impl From<PartitionedRowKey> for StoragePartitionedRowKey {
	fn from(key: PartitionedRowKey) -> Self {
		StoragePartitionedRowKey::new(key.partition, key.row)
	}
}

impl HeapSize for StoragePartitionedRowKey {
	fn heap_size(&self) -> usize {
		self.partition.heap_size()
	}
}

impl BoundedKey for StoragePartitionedRowKey {
	fn low() -> Self {
		Self {
			partition: <Asc<Partition> as BoundedKey>::low(),
			row: <Desc<RowNumber> as BoundedKey>::low(),
		}
	}
}

impl DenseKey for StoragePartitionedRowKey {
	fn successor(&self) -> Option<Self> {
		if let Some(row) = self.row.successor() {
			return Some(Self {
				partition: self.partition.clone(),
				row,
			});
		}
		Some(Self {
			partition: self.partition.successor()?,
			row: <Desc<RowNumber> as BoundedKey>::low(),
		})
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionedRowKeyRange {
	pub storage: StorageId,
}

impl PartitionedRowKeyRange {
	fn decode_key(key: &EncodedKey) -> Option<Self> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());

		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != Self::TAG {
			return None;
		}

		let storage = StorageId::from_object(de.read_object_id().ok()?)?;

		Some(PartitionedRowKeyRange {
			storage,
		})
	}
}

impl KeyRangeCodec for PartitionedRowKeyRange {
	const TAG: KeyTag = KeyTag::PartitionedRow;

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
