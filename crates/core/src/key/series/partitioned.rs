// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::Bound;

use reifydb_codec::key::{
	deserializer::KeyDeserializer,
	encoded::{EncodedKey, EncodedKeyRange},
};
use reifydb_macro::KeyCodec;
use reifydb_value::value::partition::{Partition, PartitionSpan};

use crate::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		any::{
			TaggedKey,
			field::{Field, KeyFields, Width},
		},
		bound::{OwnedField, TaggedKeyBound, TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		partition::{partition_field, partition_span_range},
		series::{lowest_variant_tag, next_variant_tag},
		tag::KeyTag,
		typed::{
			BoundedKey, DenseKey,
			direction::{Asc, Desc},
		},
	},
	metrics::heap::HeapSize,
};
#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = PartitionedSeriesRow)]
pub struct PartitionedSeriesRowKey {
	pub storage: StorageId,
	pub partition: Partition,
	pub variant_tag: Option<u8>,
	pub key: u64,
	pub sequence: u64,
}

impl PartitionedSeriesRowKey {
	pub fn new(
		storage: impl Into<StorageId>,
		partition: Partition,
		variant_tag: Option<u8>,
		key: u64,
		sequence: u64,
	) -> Self {
		Self {
			storage: storage.into(),
			partition,
			variant_tag,
			key,
			sequence,
		}
	}

	pub fn encoded(
		storage: impl Into<StorageId>,
		partition: Partition,
		variant_tag: Option<u8>,
		key: u64,
		sequence: u64,
	) -> EncodedKey {
		Self::new(storage, partition, variant_tag, key, sequence).encode()
	}

	pub fn storage_of(key: &EncodedKey) -> Option<StorageId> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());
		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != Self::TAG {
			return None;
		}
		StorageId::from_object(de.read_object_id().ok()?)
	}
}

#[derive(Debug, Clone)]
pub struct PartitionedSeriesRowKeyRange {
	pub storage: StorageId,
	pub partition: Partition,
	pub variant_tag: Option<u8>,
	pub key_start: Option<u64>,
	pub key_end: Option<u64>,
}

impl PartitionedSeriesRowKeyRange {
	pub fn storage_start(storage: impl Into<StorageId>) -> EncodedKey {
		TaggedKeyBound::prefix(PartitionedSeriesRowKey::TAG, object_fields(ObjectId::from(storage.into())))
			.encode()
	}

	pub fn storage_end(storage: impl Into<StorageId>) -> EncodedKey {
		TaggedKeyBound::prefix(
			PartitionedSeriesRowKey::TAG,
			object_fields(ObjectId::from(storage.into()).prev()),
		)
		.encode()
	}

	pub fn full_scan(storage: impl Into<StorageId>) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(PartitionedSeriesRowKey::TAG, object_fields(ObjectId::from(storage.into())))
	}

	pub fn full_scan_range(storage: impl Into<StorageId>, last: Option<&TaggedKey>) -> TaggedKeyBoundRange {
		Self::full_scan(storage).resume_after(last)
	}

	pub fn partition_range(storage: impl Into<StorageId>, partition: Partition) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			PartitionedSeriesRowKey::TAG,
			Self::partition_fields(storage.into(), partition),
		)
	}

	pub fn partition_scan_range(
		storage: impl Into<StorageId>,
		partition: Partition,
		last: Option<&TaggedKey>,
	) -> TaggedKeyBoundRange {
		Self::partition_range(storage, partition).resume_after(last)
	}

	pub fn span_scan_range(
		storage: impl Into<StorageId>,
		span: &PartitionSpan,
		last: Option<&TaggedKey>,
	) -> TaggedKeyBoundRange {
		partition_span_range(PartitionedSeriesRowKey::TAG, ObjectId::from(storage.into()), span)
			.resume_after(last)
	}

	pub fn scan_range(
		storage: impl Into<StorageId>,
		partition: Partition,
		tagged: bool,
		variant_tag: Option<u8>,
		key_start: Option<u64>,
		key_end: Option<u64>,
		last: Option<&TaggedKey>,
	) -> TaggedKeyBoundRange {
		assert!(
			!(tagged && variant_tag.is_none() && (key_start.is_some() || key_end.is_some())),
			"a key range over a tagged series needs a variant tag: the key sits after the tag in the row \
			 key, so no single range spans every tag and the range would silently match nothing"
		);
		if matches!(key_end, Some(0)) {
			return TaggedKeyBoundRange::empty(PartitionedSeriesRowKey::TAG);
		}

		PartitionedSeriesRowKeyRange {
			storage: storage.into(),
			partition,
			variant_tag,
			key_start,
			key_end,
		}
		.bounds()
		.resume_after(last)
	}

	pub fn decode_storage(key: &EncodedKey) -> Option<StorageId> {
		PartitionedSeriesRowKey::storage_of(key)
	}

	pub fn decode(range: &EncodedKeyRange) -> (Option<StorageId>, Option<StorageId>) {
		let start = match &range.start {
			Bound::Included(key) | Bound::Excluded(key) => Self::decode_storage(key),
			Bound::Unbounded => None,
		};

		let end = match &range.end {
			Bound::Included(key) | Bound::Excluded(key) => Self::decode_storage(key),
			Bound::Unbounded => None,
		};

		(start, end)
	}

	fn partition_fields(storage: StorageId, partition: Partition) -> Vec<OwnedField> {
		let mut fields = object_fields(ObjectId::from(storage)).to_vec();
		fields.push(partition_field(&partition));
		fields
	}

	fn head_fields(&self, tagged: bool) -> Vec<OwnedField> {
		let mut fields = Self::partition_fields(self.storage, self.partition.clone());
		match self.variant_tag {
			Some(tag) => {
				fields.push(Field::UDesc(Width::U8, 1));
				fields.push(Field::UDesc(Width::U8, tag as u128));
			}
			None if tagged || self.key_start.is_some() || self.key_end.is_some() => {
				fields.push(Field::UDesc(Width::U8, 0));
				fields.push(Field::UDesc(Width::U8, 0));
			}
			None => {}
		}
		fields
	}

	fn bounds(&self) -> TaggedKeyBoundRange {
		let mut start = self.head_fields(false);
		if let Some(key_val) = self.key_end {
			start.push(Field::UDesc(Width::U64, (key_val - 1) as u128));
		}
		let start = Bound::Included(TaggedKeyBound::prefix(PartitionedSeriesRowKey::TAG, start));

		let end = match self.key_start {
			Some(key_val) => {
				let mut end = self.head_fields(true);
				end.push(Field::UDesc(Width::U64, key_val as u128));
				end.push(Field::UDesc(Width::U64, 0));
				Bound::Included(TaggedKeyBound::prefix(PartitionedSeriesRowKey::TAG, end))
			}
			None => Bound::Excluded(TaggedKeyBound::prefix_end(
				PartitionedSeriesRowKey::TAG,
				Self::partition_fields(self.storage, self.partition.clone()),
			)),
		};

		TaggedKeyBoundRange {
			start,
			end,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StoragePartitionedSeriesKey {
	pub partition: Asc<Partition>,
	pub variant_tag: Desc<Option<u8>>,
	pub key: Desc<u64>,
	pub sequence: Desc<u64>,
}

impl StoragePartitionedSeriesKey {
	pub fn new(partition: Partition, variant_tag: Option<u8>, key: u64, sequence: u64) -> Self {
		Self {
			partition: Asc(partition),
			variant_tag: Desc(variant_tag),
			key: Desc(key),
			sequence: Desc(sequence),
		}
	}

	pub fn partition(&self) -> Partition {
		self.partition.0.clone()
	}

	pub fn variant_tag(&self) -> Option<u8> {
		self.variant_tag.0
	}

	pub fn key(&self) -> u64 {
		self.key.0
	}

	pub fn sequence(&self) -> u64 {
		self.sequence.0
	}

	pub fn with_storage(&self, storage: StorageId) -> PartitionedSeriesRowKey {
		PartitionedSeriesRowKey {
			storage,
			partition: self.partition(),
			variant_tag: self.variant_tag(),
			key: self.key(),
			sequence: self.sequence(),
		}
	}
}

impl From<PartitionedSeriesRowKey> for StoragePartitionedSeriesKey {
	fn from(key: PartitionedSeriesRowKey) -> Self {
		StoragePartitionedSeriesKey::new(key.partition, key.variant_tag, key.key, key.sequence)
	}
}

impl HeapSize for StoragePartitionedSeriesKey {
	fn heap_size(&self) -> usize {
		self.partition.heap_size()
	}
}

impl BoundedKey for StoragePartitionedSeriesKey {
	fn low() -> Self {
		Self {
			partition: <Asc<Partition> as BoundedKey>::low(),
			variant_tag: lowest_variant_tag(),
			key: <Desc<u64> as BoundedKey>::low(),
			sequence: <Desc<u64> as BoundedKey>::low(),
		}
	}
}

impl DenseKey for StoragePartitionedSeriesKey {
	fn successor(&self) -> Option<Self> {
		if let Some(sequence) = self.sequence.successor() {
			return Some(Self {
				sequence,
				..self.clone()
			});
		}
		if let Some(key) = self.key.successor() {
			return Some(Self {
				key,
				sequence: <Desc<u64> as BoundedKey>::low(),
				..self.clone()
			});
		}
		if let Some(variant_tag) = next_variant_tag(self.variant_tag) {
			return Some(Self {
				partition: self.partition.clone(),
				variant_tag,
				key: <Desc<u64> as BoundedKey>::low(),
				sequence: <Desc<u64> as BoundedKey>::low(),
			});
		}
		Some(Self {
			partition: self.partition.successor()?,
			variant_tag: lowest_variant_tag(),
			key: <Desc<u64> as BoundedKey>::low(),
			sequence: <Desc<u64> as BoundedKey>::low(),
		})
	}
}
