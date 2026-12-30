// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{
	common::CommitVersion,
	interface::store::cursor::Cursor,
	key::{
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
		series::{StorageSeriesKey, partitioned::StoragePartitionedSeriesKey},
	},
	metrics::page_cache::PageCacheMetrics,
};
use reifydb_runtime::{context::transaction::TransactionContext, shutdown::Shutdown};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard};
use reifydb_store_commit::{
	MultiVersionScope, RangeBatch, RangeCursor, RangeStop, RawEntry, TierBatch, VersionedGetResult,
};
use reifydb_value::{
	byte_size::ByteSize,
	count::Count,
	value::{datetime::DateTime, partition::Partition},
};

use crate::{
	filter::MultiKeys,
	tier::{TierStorage, range::NarrowLayout},
};

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod sqlite;

use reifydb_value::error::ValueError;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use sqlite::storage::SqlitePersistentStorage;

use crate::filter::key::KeyFilter;

pub struct NarrowRangeRequest<'a, K> {
	pub table: EntryKind,
	pub start: Bound<&'a K>,
	pub end: Bound<&'a K>,
	pub scope: MultiVersionScope,
	pub batch_size: usize,
	pub descending: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EstimatedTableSize {
	pub table: EntryKind,
	pub rows: Count,
	pub bytes: ByteSize,
}

#[derive(Clone)]
#[cfg_attr(all(feature = "sqlite", not(target_arch = "wasm32")), repr(u8))]
pub enum MultiPersistentTier {
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	Sqlite(SqlitePersistentStorage) = 0,
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl MultiPersistentTier {
	pub(crate) fn range_next_row(
		&self,
		ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StorageRowKey>,
		request: NarrowRangeRequest<'_, StorageRowKey>,
	) -> Result<RangeBatch<StorageRowKey>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.range_chunk_row(ctx, cursor, request),
		}
	}

	pub(crate) fn range_next_partitioned_row(
		&self,
		ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StoragePartitionedRowKey>,
		request: NarrowRangeRequest<'_, StoragePartitionedRowKey>,
	) -> Result<RangeBatch<StoragePartitionedRowKey>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.range_chunk_partitioned(ctx, cursor, request),
		}
	}

	pub(crate) fn newest_partitioned_rows(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		partitions: &[Partition],
		scope: MultiVersionScope,
	) -> Result<Vec<Option<RawEntry<StoragePartitionedRowKey>>>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.newest_partitioned_rows(ctx, table, partitions, scope),
		}
	}

	pub(crate) fn range_next_series(
		&self,
		ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StorageSeriesKey>,
		request: NarrowRangeRequest<'_, StorageSeriesKey>,
	) -> Result<RangeBatch<StorageSeriesKey>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.range_chunk_series(ctx, cursor, request),
		}
	}

	pub(crate) fn range_next_partitioned_series(
		&self,
		ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StoragePartitionedSeriesKey>,
		request: NarrowRangeRequest<'_, StoragePartitionedSeriesKey>,
	) -> Result<RangeBatch<StoragePartitionedSeriesKey>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.range_chunk_partitioned_series(ctx, cursor, request),
		}
	}
}

#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
impl MultiPersistentTier {
	pub(crate) fn range_next_row(
		&self,
		_ctx: &TransactionContext,
		_cursor: &mut Cursor<RangeStop, StorageRowKey>,
		_request: NarrowRangeRequest<'_, StorageRowKey>,
	) -> Result<RangeBatch<StorageRowKey>, ValueError> {
		match *self {}
	}

	pub(crate) fn range_next_partitioned_row(
		&self,
		_ctx: &TransactionContext,
		_cursor: &mut Cursor<RangeStop, StoragePartitionedRowKey>,
		_request: NarrowRangeRequest<'_, StoragePartitionedRowKey>,
	) -> Result<RangeBatch<StoragePartitionedRowKey>, ValueError> {
		match *self {}
	}

	pub(crate) fn newest_partitioned_rows(
		&self,
		_ctx: &TransactionContext,
		_table: EntryKind,
		_partitions: &[Partition],
		_scope: MultiVersionScope,
	) -> Result<Vec<Option<RawEntry<StoragePartitionedRowKey>>>, ValueError> {
		match *self {}
	}

	pub(crate) fn range_next_series(
		&self,
		_ctx: &TransactionContext,
		_cursor: &mut Cursor<RangeStop, StorageSeriesKey>,
		_request: NarrowRangeRequest<'_, StorageSeriesKey>,
	) -> Result<RangeBatch<StorageSeriesKey>, ValueError> {
		match *self {}
	}

	pub(crate) fn range_next_partitioned_series(
		&self,
		_ctx: &TransactionContext,
		_cursor: &mut Cursor<RangeStop, StoragePartitionedSeriesKey>,
		_request: NarrowRangeRequest<'_, StoragePartitionedSeriesKey>,
	) -> Result<RangeBatch<StoragePartitionedSeriesKey>, ValueError> {
		match *self {}
	}
}

pub trait PersistentRangeLayout: NarrowLayout {
	fn range_next(
		ctx: &TransactionContext,
		persistent: &MultiPersistentTier,
		cursor: &mut Cursor<RangeStop, Self>,
		request: NarrowRangeRequest<'_, Self>,
	) -> Result<RangeBatch<Self>, ValueError>;
}

impl PersistentRangeLayout for StorageRowKey {
	fn range_next(
		ctx: &TransactionContext,
		persistent: &MultiPersistentTier,
		cursor: &mut Cursor<RangeStop, Self>,
		request: NarrowRangeRequest<'_, Self>,
	) -> Result<RangeBatch<Self>, ValueError> {
		persistent.range_next_row(ctx, cursor, request)
	}
}

impl PersistentRangeLayout for StoragePartitionedRowKey {
	fn range_next(
		ctx: &TransactionContext,
		persistent: &MultiPersistentTier,
		cursor: &mut Cursor<RangeStop, Self>,
		request: NarrowRangeRequest<'_, Self>,
	) -> Result<RangeBatch<Self>, ValueError> {
		persistent.range_next_partitioned_row(ctx, cursor, request)
	}
}

impl PersistentRangeLayout for StorageSeriesKey {
	fn range_next(
		ctx: &TransactionContext,
		persistent: &MultiPersistentTier,
		cursor: &mut Cursor<RangeStop, Self>,
		request: NarrowRangeRequest<'_, Self>,
	) -> Result<RangeBatch<Self>, ValueError> {
		persistent.range_next_series(ctx, cursor, request)
	}
}

impl PersistentRangeLayout for StoragePartitionedSeriesKey {
	fn range_next(
		ctx: &TransactionContext,
		persistent: &MultiPersistentTier,
		cursor: &mut Cursor<RangeStop, Self>,
		request: NarrowRangeRequest<'_, Self>,
	) -> Result<RangeBatch<Self>, ValueError> {
		persistent.range_next_partitioned_series(ctx, cursor, request)
	}
}

impl Shutdown for MultiPersistentTier {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			MultiPersistentTier::Sqlite(s) => s.shutdown(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => Ok(()),
		}
	}
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl MultiPersistentTier {
	pub fn sqlite(config: SqliteConfig) -> Self {
		MultiPersistentTier::Sqlite(SqlitePersistentStorage::new(config))
	}

	pub fn sqlite_in_memory() -> (Self, SqliteTempPathGuard) {
		let (storage, guard) = SqlitePersistentStorage::in_memory();
		(MultiPersistentTier::Sqlite(storage), guard)
	}

	pub fn sqlite_storage(&self) -> &SqlitePersistentStorage {
		match self {
			MultiPersistentTier::Sqlite(storage) => storage,
		}
	}

	pub fn filter(&self) -> &KeyFilter<MultiKeys> {
		match self {
			MultiPersistentTier::Sqlite(storage) => storage.filter(),
		}
	}

	pub fn page_cache_metrics(&self) -> PageCacheMetrics {
		match self {
			MultiPersistentTier::Sqlite(storage) => storage.page_cache_metrics(),
		}
	}

	pub fn estimated_table_sizes(&self) -> Vec<EstimatedTableSize> {
		match self {
			MultiPersistentTier::Sqlite(storage) => storage.estimated_table_sizes(),
		}
	}

	pub fn set_checkpoint_threshold(&self, frames: u32) {
		match self {
			MultiPersistentTier::Sqlite(s) => s.set_checkpoint_threshold(frames),
		}
	}

	pub fn expired_keys(
		&self,
		table: EntryKind,
		floor: DateTime,
		cursor: Option<(DateTime, &[u8])>,
		limit: usize,
	) -> Result<Vec<(EncodedKey, DateTime)>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.expired_keys(table, floor, cursor, limit),
		}
	}

	pub fn list_current_entries(&self) -> Result<Vec<EntryKind>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.list_current_entries(),
		}
	}

	pub fn set_collecting_accepted(
		&self,
		version: CommitVersion,
		batches: TierBatch,
	) -> Result<Vec<EncodedKey>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.set_collecting_accepted(version, batches),
		}
	}

	pub fn persist_sweep(
		&self,
		batches: Vec<(CommitVersion, TierBatch)>,
		saved_through: Option<CommitVersion>,
	) -> Result<Vec<EncodedKey>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.persist_sweep(batches, saved_through),
		}
	}

	pub fn saved_through(&self) -> Result<CommitVersion, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.saved_through(),
		}
	}

	pub fn is_shut_down(&self) -> bool {
		match self {
			MultiPersistentTier::Sqlite(s) => s.is_shut_down(),
		}
	}

	pub fn persisted_high_water(&self) -> Result<CommitVersion, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.persisted_high_water(),
		}
	}
}

#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
impl MultiPersistentTier {
	pub fn filter(&self) -> &KeyFilter<MultiKeys> {
		match *self {}
	}

	pub fn page_cache_metrics(&self) -> PageCacheMetrics {
		match *self {}
	}

	pub fn estimated_table_sizes(&self) -> Vec<EstimatedTableSize> {
		match *self {}
	}

	pub fn set_checkpoint_threshold(&self, _frames: u32) {
		match *self {}
	}

	pub fn expired_keys(
		&self,
		_table: EntryKind,
		_floor: DateTime,
		_cursor: Option<(DateTime, &[u8])>,
		_limit: usize,
	) -> Result<Vec<(EncodedKey, DateTime)>, ValueError> {
		match *self {}
	}

	pub fn list_current_entries(&self) -> Result<Vec<EntryKind>, ValueError> {
		match *self {}
	}

	pub fn persist_sweep(
		&self,
		_batches: Vec<(CommitVersion, TierBatch)>,
		_saved_through: Option<CommitVersion>,
	) -> Result<Vec<EncodedKey>, ValueError> {
		match *self {}
	}

	pub fn saved_through(&self) -> Result<CommitVersion, ValueError> {
		Ok(CommitVersion(0))
	}

	pub fn is_shut_down(&self) -> bool {
		match *self {}
	}

	pub fn persisted_high_water(&self) -> Result<CommitVersion, ValueError> {
		match *self {}
	}
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl TierStorage for MultiPersistentTier {
	fn get(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		keys: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.get(ctx, table, keys, version),
		}
	}

	fn set(&self, version: CommitVersion, batches: TierBatch) -> Result<(), ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.set(version, batches),
		}
	}

	fn range_next(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => {
				s.range_next(ctx, table, cursor, start, end, scope, batch_size)
			}
		}
	}

	fn range_rev_next(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => {
				s.range_rev_next(ctx, table, cursor, start, end, scope, batch_size)
			}
		}
	}

	fn ensure_table(&self, table: EntryKind) -> Result<(), ValueError> {
		match self {
			MultiPersistentTier::Sqlite(s) => s.ensure_table(table),
		}
	}
}

#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
impl TierStorage for MultiPersistentTier {
	fn get(
		&self,
		_ctx: &TransactionContext,
		_table: EntryKind,
		_keys: &[&[u8]],
		_version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		match *self {}
	}

	fn set(&self, _version: CommitVersion, _batches: TierBatch) -> Result<(), ValueError> {
		match *self {}
	}

	fn range_next(
		&self,
		_ctx: &TransactionContext,
		_table: EntryKind,
		_cursor: &mut RangeCursor,
		_start: Bound<&[u8]>,
		_end: Bound<&[u8]>,
		_scope: MultiVersionScope,
		_batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match *self {}
	}

	fn range_rev_next(
		&self,
		_ctx: &TransactionContext,
		_table: EntryKind,
		_cursor: &mut RangeCursor,
		_start: Bound<&[u8]>,
		_end: Bound<&[u8]>,
		_scope: MultiVersionScope,
		_batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match *self {}
	}

	fn ensure_table(&self, _table: EntryKind) -> Result<(), ValueError> {
		match *self {}
	}
}
