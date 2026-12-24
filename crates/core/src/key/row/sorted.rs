// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::Bound};

use reifydb_codec::key::{
	ByteSink,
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
		any::{
			TaggedKey,
			field::{Field, KeyFields, RawEncoding, Width},
		},
		bound::{TaggedKeyBoundRange, object_fields},
		catalog::{KeyDeserializerCatalogExt, KeySerializerCatalogExt},
		partition::{partition_field, partition_span_range},
		sort_run::SortRun,
		tag::KeyTag,
		typed::direction::{Asc, Desc},
	},
};

pub(crate) const SORT_RUN_MARKER: u8 = 0x00;
pub(crate) const SORT_RUN_ZERO: u8 = 0xff;
pub(crate) const SORT_RUN_END: u8 = 0x00;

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
	read_sort_run_bytes(de).map(SortRun::new)
}

pub(crate) fn read_sort_run_bytes(de: &mut KeyDeserializer) -> Option<Vec<u8>> {
	let mut run: Vec<u8> = Vec::new();
	loop {
		let byte = de.read_raw(1).ok()?[0];
		if byte != SORT_RUN_MARKER {
			run.push(byte);
			continue;
		}
		match de.read_raw(1).ok()?[0] {
			SORT_RUN_END => return Some(run),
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

pub(crate) fn bound_storage_of(bound: &Bound<EncodedKey>, kind: KeyTag) -> Option<StorageId> {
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
			.then_with(|| self.partition.cmp(&other.partition))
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

	pub fn span_scan_range(
		storage: impl Into<StorageId>,
		span: &PartitionSpan,
		last: Option<&TaggedKey>,
	) -> TaggedKeyBoundRange {
		partition_span_range(Self::TAG, ObjectId::from(storage.into()), span).resume_after(last)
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
