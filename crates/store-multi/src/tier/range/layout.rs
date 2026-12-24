// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::{EntryKind, EntryLayout};
use reifydb_model::{
	interface::catalog::storage::StorageId,
	key::{
		row::{
			RowKey, StorageRowKey,
			partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
		},
		series::{
			SeriesRowKey, SeriesRowKeyRange, StorageSeriesKey,
			partitioned::{
				PartitionedSeriesRowKey, PartitionedSeriesRowKeyRange, StoragePartitionedSeriesKey,
			},
		},
	},
};

use crate::tier::range::NarrowLayout;

impl NarrowLayout for StorageRowKey {
	type Wide = RowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::Source(storage, EntryLayout::Row)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::Source(storage, EntryLayout::Row) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = RowKey::decode(key)?;
		(row.storage == storage).then(|| StorageRowKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		RowKey::encoded(storage, key.row())
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		RowKey::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		RowKey::storage_end(storage)
	}
}

impl NarrowLayout for StoragePartitionedRowKey {
	type Wide = PartitionedRowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::PartitionedSource(storage, EntryLayout::Row)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::PartitionedSource(storage, EntryLayout::Row) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = PartitionedRowKey::decode(key)?;
		(row.storage == storage).then(|| StoragePartitionedRowKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		PartitionedRowKey::encoded(storage, key.partition(), key.row())
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		PartitionedRowKey::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		PartitionedRowKey::storage_end(storage)
	}
}

impl NarrowLayout for StorageSeriesKey {
	type Wide = SeriesRowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::Source(storage, EntryLayout::Series)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::Source(storage, EntryLayout::Series) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = SeriesRowKey::decode(key)?;
		(row.storage == storage).then(|| StorageSeriesKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		key.with_storage(storage).encode()
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		SeriesRowKeyRange::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		SeriesRowKeyRange::storage_end(storage)
	}
}

impl NarrowLayout for StoragePartitionedSeriesKey {
	type Wide = PartitionedSeriesRowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::PartitionedSource(storage, EntryLayout::Series)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::PartitionedSource(storage, EntryLayout::Series) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = PartitionedSeriesRowKey::decode(key)?;
		(row.storage == storage).then(|| StoragePartitionedSeriesKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		key.with_storage(storage).encode()
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		PartitionedSeriesRowKeyRange::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		PartitionedSeriesRowKeyRange::storage_end(storage)
	}
}
