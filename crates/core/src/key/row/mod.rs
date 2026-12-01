// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::Bound};

use reifydb_codec::{
	key::{
		ByteSink,
		deserializer::KeyDeserializer,
		encoded::{EncodedKey, EncodedKeyRange},
		serializer::KeySerializer,
	},
	row::shape::fingerprint::RowShapeFingerprint,
};
use reifydb_macro::KeyCodec;
use reifydb_value::value::{partition::Partition, row_number::RowNumber};
use serde::{Deserialize, Serialize};

use super::{KeyRangeCodec, KeyTag};
use crate::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{
		any::{Field, KeyFields, RawEncoding, TaggedKey, Width},
		bound::{TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		sort_run::SortRun,
		typed::{
			BoundedKey, DenseKey,
			direction::{Asc, Desc},
		},
	},
	metrics::heap::HeapSize,
};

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

#[derive(Debug, Clone, PartialEq, KeyCodec, Eq, Hash)]
#[key(tag = SortedViewRow)]
pub struct SortedViewRowKey {
	pub storage: StorageId,
	pub run: SortRun,
	pub row: Asc<RowNumber>,
}

impl Ord for SortedViewRowKey {
	fn cmp(&self, other: &Self) -> Ordering {
		storage_order(self.storage)
			.cmp(&storage_order(other.storage))
			.then_with(|| self.run.cmp(&other.run))
			.then_with(|| self.row.cmp(&other.row))
	}
}

impl PartialOrd for SortedViewRowKey {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl SortedViewRowKey {
	pub fn new(storage: impl Into<StorageId>, run: SortRun, row: RowNumber) -> Self {
		Self {
			storage: storage.into(),
			run,
			row: Asc(row),
		}
	}

	pub fn encoded(storage: impl Into<StorageId>, run: SortRun, row: RowNumber) -> EncodedKey {
		Self::new(storage, run, row).encode()
	}

	pub fn storage_start(storage: impl Into<StorageId>) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer.extend_u8(Self::TAG as u8).extend_object_id(storage.into());
		serializer.to_encoded_key()
	}

	pub fn storage_scan(storage: impl Into<StorageId>) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, object_fields(ObjectId::from(storage.into())))
	}

	pub fn scan_range(storage: impl Into<StorageId>, last: Option<&TaggedKey>) -> TaggedKeyBoundRange {
		Self::storage_scan(storage).resume_after(last)
	}

	pub fn storage_of(key: &EncodedKey) -> Option<StorageId> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());
		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != Self::TAG {
			return None;
		}
		StorageId::from_object(de.read_object_id().ok()?)
	}

	pub fn row_of(key: &EncodedKey) -> Option<RowNumber> {
		let bytes = key.as_slice();
		if KeyTag::of(bytes)? != Self::TAG {
			return None;
		}
		let tail = bytes.len().checked_sub(8)?;
		Some(RowNumber(u64::from_be_bytes(bytes[tail..].try_into().ok()?)))
	}

	pub fn range_storage_of(range: &EncodedKeyRange) -> Option<StorageId> {
		let start = bound_storage_of(&range.start, Self::TAG)?;
		bound_storage_of(&range.end, Self::TAG)?;
		Some(start)
	}
}

const SORT_RUN_MARKER: u8 = 0x00;
const SORT_RUN_ZERO: u8 = 0xff;
const SORT_RUN_END: u8 = 0x00;

pub(crate) fn encode_sort_run<B: ByteSink>(run: &[u8], out: &mut B) {
	for &byte in run {
		if byte == SORT_RUN_MARKER {
			out.extend_from_slice(&[SORT_RUN_MARKER, SORT_RUN_ZERO]);
		} else {
			out.push(byte);
		}
	}
	out.extend_from_slice(&[SORT_RUN_MARKER, SORT_RUN_END]);
}

fn extend_sort_run(serializer: &mut KeySerializer, run: &SortRun) {
	encode_sort_run(run.as_slice(), serializer);
}

fn read_sort_run(de: &mut KeyDeserializer) -> Option<SortRun> {
	let mut run: Vec<u8> = Vec::new();
	loop {
		let byte = de.read_raw(1).ok()?[0];
		if byte != SORT_RUN_MARKER {
			run.push(byte);
			continue;
		}
		match de.read_raw(1).ok()?[0] {
			SORT_RUN_END => return Some(SortRun::new(run)),
			SORT_RUN_ZERO => run.push(0x00),
			_ => return None,
		}
	}
}

fn read_row_tail(de: &mut KeyDeserializer) -> Option<Asc<RowNumber>> {
	let bytes: [u8; 8] = de.read_raw(8).ok()?.try_into().ok()?;
	Some(Asc(RowNumber(u64::from_be_bytes(bytes))))
}

fn storage_order(storage: StorageId) -> (u8, Desc<u64>) {
	(ObjectId::from(storage).type_tag(), Desc(storage.as_u64()))
}

fn bound_storage_of(bound: &Bound<EncodedKey>, kind: KeyTag) -> Option<StorageId> {
	let key = match bound {
		Bound::Included(key) | Bound::Excluded(key) => key,
		Bound::Unbounded => return None,
	};
	let mut de = KeyDeserializer::from_bytes(key.as_slice());
	if KeyTag::try_from(de.read_u8().ok()?).ok()? != kind {
		return None;
	}
	StorageId::from_object(de.read_object_id().ok()?)
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Eq, Hash)]
#[key(tag = PartitionedSortedViewRow)]
pub struct PartitionedSortedViewRowKey {
	pub storage: StorageId,
	pub partition: Partition,
	pub run: SortRun,
	pub row: Asc<RowNumber>,
}

impl Ord for PartitionedSortedViewRowKey {
	fn cmp(&self, other: &Self) -> Ordering {
		storage_order(self.storage)
			.cmp(&storage_order(other.storage))
			.then_with(|| Desc(self.partition).cmp(&Desc(other.partition)))
			.then_with(|| self.run.cmp(&other.run))
			.then_with(|| self.row.cmp(&other.row))
	}
}

impl PartialOrd for PartitionedSortedViewRowKey {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl PartitionedSortedViewRowKey {
	pub fn new(storage: impl Into<StorageId>, partition: Partition, run: SortRun, row: RowNumber) -> Self {
		Self {
			storage: storage.into(),
			partition,
			run,
			row: Asc(row),
		}
	}

	pub fn encoded(
		storage: impl Into<StorageId>,
		partition: Partition,
		run: SortRun,
		row: RowNumber,
	) -> EncodedKey {
		Self::new(storage, partition, run, row).encode()
	}

	pub fn storage_start(storage: impl Into<StorageId>) -> EncodedKey {
		let mut serializer = KeySerializer::with_capacity(10);
		serializer.extend_u8(Self::TAG as u8).extend_object_id(storage.into());
		serializer.to_encoded_key()
	}

	pub fn storage_scan(storage: impl Into<StorageId>) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(Self::TAG, object_fields(ObjectId::from(storage.into())))
	}

	pub fn scan_range(storage: impl Into<StorageId>, last: Option<&TaggedKey>) -> TaggedKeyBoundRange {
		Self::storage_scan(storage).resume_after(last)
	}

	pub fn partition_range(storage: impl Into<StorageId>, partition: Partition) -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::prefix(
			Self::TAG,
			object_fields(ObjectId::from(storage.into()))
				.into_iter()
				.chain([Field::UDesc(Width::U128, partition.0)])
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

	pub fn storage_of(key: &EncodedKey) -> Option<StorageId> {
		let mut de = KeyDeserializer::from_bytes(key.as_slice());
		let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
		if kind != Self::TAG {
			return None;
		}
		StorageId::from_object(de.read_object_id().ok()?)
	}

	pub fn row_of(key: &EncodedKey) -> Option<RowNumber> {
		let bytes = key.as_slice();
		if KeyTag::of(bytes)? != Self::TAG {
			return None;
		}
		let tail = bytes.len().checked_sub(8)?;
		Some(RowNumber(u64::from_be_bytes(bytes[tail..].try_into().ok()?)))
	}

	pub fn range_storage_of(range: &EncodedKeyRange) -> Option<StorageId> {
		let start = bound_storage_of(&range.start, Self::TAG)?;
		bound_storage_of(&range.end, Self::TAG)?;
		Some(start)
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

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RowSequence)]
pub struct RowSequenceKey {
	pub storage: StorageId,
}

impl RowSequenceKey {
	pub fn new(storage: StorageId) -> Self {
		Self {
			storage,
		}
	}

	pub fn encoded(storage: impl Into<StorageId>) -> EncodedKey {
		Self::new(storage.into()).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, KeyCodec, Hash)]
#[key(tag = RowSettings)]
pub struct RowSettingsKey {
	pub storage: StorageId,
}

impl RowSettingsKey {
	pub fn new(storage: StorageId) -> Self {
		Self {
			storage,
		}
	}

	pub fn encoded(storage: StorageId) -> EncodedKey {
		Self::new(storage).encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RowShape)]
pub struct RowShapeKey {
	pub fingerprint: RowShapeFingerprint,
}

impl RowShapeKey {
	pub fn new(fingerprint: RowShapeFingerprint) -> Self {
		Self {
			fingerprint,
		}
	}

	pub fn encoded(fingerprint: RowShapeFingerprint) -> EncodedKey {
		Self {
			fingerprint,
		}
		.encode()
	}

	pub fn full_scan() -> TaggedKeyBoundRange {
		TaggedKeyBoundRange::kind(Self::TAG)
	}
}

#[derive(Debug, Clone, PartialEq, KeyCodec, Hash)]
#[key(tag = RowShapeField)]
pub struct RowShapeFieldKey {
	pub shape_fingerprint: RowShapeFingerprint,
	pub field_index: u16,
}

impl RowShapeFieldKey {
	pub fn new(shape_fingerprint: RowShapeFingerprint, field_index: u16) -> Self {
		Self {
			shape_fingerprint,
			field_index,
		}
	}

	pub fn encoded(shape_fingerprint: RowShapeFingerprint, field_index: u16) -> EncodedKey {
		Self::new(shape_fingerprint, field_index).encode()
	}
}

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
				.chain([Field::UDesc(Width::U128, partition.0)])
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

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StoragePartitionedRowKey {
	pub partition: Desc<Partition>,
	pub row: Desc<RowNumber>,
}

impl StoragePartitionedRowKey {
	pub fn new(partition: Partition, row: RowNumber) -> Self {
		Self {
			partition: Desc(partition),
			row: Desc(row),
		}
	}

	pub fn partition(self) -> Partition {
		self.partition.0
	}

	pub fn row(self) -> RowNumber {
		self.row.0
	}

	pub fn partition_hi(self) -> u64 {
		(self.partition().0 >> 64) as u64
	}

	pub fn partition_lo(self) -> u64 {
		self.partition().0 as u64
	}

	pub fn from_halves(partition_hi: u64, partition_lo: u64, row: RowNumber) -> Self {
		Self::new(Partition(((partition_hi as u128) << 64) | partition_lo as u128), row)
	}

	pub fn with_storage(self, storage: StorageId) -> PartitionedRowKey {
		PartitionedRowKey {
			storage,
			partition: self.partition(),
			row: self.row(),
		}
	}
}

impl From<PartitionedRowKey> for StoragePartitionedRowKey {
	fn from(key: PartitionedRowKey) -> Self {
		StoragePartitionedRowKey::new(key.partition, key.row)
	}
}

impl HeapSize for StoragePartitionedRowKey {
	fn heap_size(&self) -> usize {
		0
	}
}

impl BoundedKey for StoragePartitionedRowKey {
	fn low() -> Self {
		Self {
			partition: <Desc<Partition> as BoundedKey>::low(),
			row: <Desc<RowNumber> as BoundedKey>::low(),
		}
	}
}

impl DenseKey for StoragePartitionedRowKey {
	fn successor(&self) -> Option<Self> {
		if let Some(row) = self.row.successor() {
			return Some(Self {
				partition: self.partition,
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

#[cfg(test)]
mod tests;
