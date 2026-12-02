// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::Bound;

use reifydb_codec::key::{
	deserializer::KeyDeserializer,
	encoded::{EncodedKey, EncodedKeyRange},
};
use reifydb_macro::KeyCodec;
use reifydb_value::value::partition::Partition;

use super::KeyTag;
use crate::{
	interface::catalog::{id::buffer::SeriesId, object::ObjectId, storage::StorageId},
	key::{
		any::{
			TaggedKey,
			field::{Field, KeyFields, Width},
		},
		bound::{OwnedField, TaggedKeyBound, TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		typed::{BoundedKey, DenseKey, direction::Desc},
	},
	metrics::heap::HeapSize,
};
pub mod partitioned;

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = Series)]
pub struct SeriesKey {
	pub series: SeriesId,
}

impl SeriesKey {
	pub fn new(series: SeriesId) -> Self {
		Self {
			series,
		}
	}

	pub fn encoded(series: impl Into<SeriesId>) -> EncodedKey {
		Self::new(series.into()).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = SeriesPartitionMetadata)]
pub struct SeriesPartitionMetadataKey {
	pub storage: StorageId,
	pub partition: Partition,
}

impl SeriesPartitionMetadataKey {
	pub fn new(storage: impl Into<StorageId>, partition: Partition) -> Self {
		Self {
			storage: storage.into(),
			partition,
		}
	}

	pub fn encoded(storage: impl Into<StorageId>, partition: Partition) -> EncodedKey {
		Self::new(storage, partition).encode()
	}

	pub fn full_scan(storage: impl Into<StorageId>) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, object_fields(ObjectId::from(storage.into())))
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = SeriesRow)]
pub struct SeriesRowKey {
	pub storage: StorageId,
	pub variant_tag: Option<u8>,
	pub key: u64,
	pub sequence: u64,
}

#[derive(Debug, Clone)]
pub struct SeriesRowKeyRange {
	pub storage: StorageId,
	pub variant_tag: Option<u8>,
	pub key_start: Option<u64>,
	pub key_end: Option<u64>,
}

impl SeriesRowKeyRange {
	pub fn storage_start(storage: StorageId) -> EncodedKey {
		TaggedKeyBound::prefix(SeriesRowKey::TAG, object_fields(ObjectId::from(storage))).encode()
	}

	pub fn storage_end(storage: StorageId) -> EncodedKey {
		TaggedKeyBound::prefix(SeriesRowKey::TAG, object_fields(ObjectId::from(storage).prev())).encode()
	}

	pub fn full_scan(storage: StorageId, variant_tag: Option<u8>) -> TaggedKeyBoundRange {
		SeriesRowKeyRange {
			storage,
			variant_tag,
			key_start: None,
			key_end: None,
		}
		.bounds()
	}

	pub fn scan_range(
		storage: StorageId,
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
			return TaggedKeyBoundRange::empty(SeriesRowKey::TAG);
		}

		SeriesRowKeyRange {
			storage,
			variant_tag,
			key_start,
			key_end,
		}
		.bounds()
		.resume_after(last)
	}

	pub fn decode_storage(key: &EncodedKey) -> Option<StorageId> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());

		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != SeriesRowKey::TAG {
			return None;
		}

		StorageId::from_object(de.read_object_id().ok()?)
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

	fn head_fields(&self, tagged: bool) -> Vec<OwnedField> {
		let mut fields = object_fields(ObjectId::from(self.storage)).to_vec();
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
		let start = Bound::Included(TaggedKeyBound::prefix(SeriesRowKey::TAG, start));

		let end = match self.key_start {
			Some(key_val) => {
				let mut end = self.head_fields(true);
				end.push(Field::UDesc(Width::U64, key_val as u128));
				end.push(Field::UDesc(Width::U64, 0));
				Bound::Included(TaggedKeyBound::prefix(SeriesRowKey::TAG, end))
			}
			None => Bound::Excluded(TaggedKeyBound::prefix_end(
				SeriesRowKey::TAG,
				object_fields(ObjectId::from(self.storage)),
			)),
		};

		TaggedKeyBoundRange {
			start,
			end,
		}
	}
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StorageSeriesKey {
	pub variant_tag: Desc<Option<u8>>,
	pub key: Desc<u64>,
	pub sequence: Desc<u64>,
}

impl StorageSeriesKey {
	pub fn new(variant_tag: Option<u8>, key: u64, sequence: u64) -> Self {
		Self {
			variant_tag: Desc(variant_tag),
			key: Desc(key),
			sequence: Desc(sequence),
		}
	}

	pub fn variant_tag(self) -> Option<u8> {
		self.variant_tag.0
	}

	pub fn key(self) -> u64 {
		self.key.0
	}

	pub fn sequence(self) -> u64 {
		self.sequence.0
	}

	pub fn with_storage(self, storage: StorageId) -> SeriesRowKey {
		SeriesRowKey {
			storage,
			variant_tag: self.variant_tag(),
			key: self.key(),
			sequence: self.sequence(),
		}
	}
}

impl From<SeriesRowKey> for StorageSeriesKey {
	fn from(key: SeriesRowKey) -> Self {
		StorageSeriesKey::new(key.variant_tag, key.key, key.sequence)
	}
}

impl HeapSize for StorageSeriesKey {
	fn heap_size(&self) -> usize {
		0
	}
}

impl BoundedKey for StorageSeriesKey {
	fn low() -> Self {
		Self {
			variant_tag: lowest_variant_tag(),
			key: <Desc<u64> as BoundedKey>::low(),
			sequence: <Desc<u64> as BoundedKey>::low(),
		}
	}
}

impl DenseKey for StorageSeriesKey {
	fn successor(&self) -> Option<Self> {
		if let Some(sequence) = self.sequence.successor() {
			return Some(Self {
				variant_tag: self.variant_tag,
				key: self.key,
				sequence,
			});
		}
		if let Some(key) = self.key.successor() {
			return Some(Self {
				variant_tag: self.variant_tag,
				key,
				sequence: <Desc<u64> as BoundedKey>::low(),
			});
		}
		Some(Self {
			variant_tag: next_variant_tag(self.variant_tag)?,
			key: <Desc<u64> as BoundedKey>::low(),
			sequence: <Desc<u64> as BoundedKey>::low(),
		})
	}
}

fn lowest_variant_tag() -> Desc<Option<u8>> {
	Desc(Some(u8::MAX))
}

fn next_variant_tag(tag: Desc<Option<u8>>) -> Option<Desc<Option<u8>>> {
	match tag.0 {
		Some(0) => Some(Desc(None)),
		Some(value) => Some(Desc(Some(value - 1))),
		None => None,
	}
}

#[cfg(test)]
mod tests;
