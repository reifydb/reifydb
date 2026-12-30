// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::wal::lsn::Lsn;
use reifydb_runtime::{context::transaction::TransactionContext, shutdown::Shutdown};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard};
use reifydb_value::{byte_size::ByteSize, count::Count, util::cowvec::CowVec};

use crate::tier::{RangeBatch, RangeCursor, TierBackend, TierStorage};

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod sqlite;

use reifydb_value::error::ValueError;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use sqlite::storage::SqlitePersistentStorage;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SinglePageCacheMetrics {
	pub used: ByteSize,
	pub hits: Count,
	pub misses: Count,
	pub connections_sampled: Count,
	pub connections_total: Count,
}

#[derive(Clone)]
#[cfg_attr(all(feature = "sqlite", not(target_arch = "wasm32")), repr(u8))]
pub enum SinglePersistentTier {
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	Sqlite(SqlitePersistentStorage) = 0,
}

impl Shutdown for SinglePersistentTier {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			SinglePersistentTier::Sqlite(s) => s.shutdown(),
			#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
			_ => Ok(()),
		}
	}
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl SinglePersistentTier {
	pub fn sqlite(config: SqliteConfig) -> Self {
		SinglePersistentTier::Sqlite(SqlitePersistentStorage::new(config))
	}

	pub fn sqlite_in_memory() -> (Self, SqliteTempPathGuard) {
		let (storage, guard) = SqlitePersistentStorage::in_memory();
		(SinglePersistentTier::Sqlite(storage), guard)
	}

	pub fn page_cache_metrics(&self) -> SinglePageCacheMetrics {
		match self {
			SinglePersistentTier::Sqlite(storage) => storage.page_cache_metrics(),
		}
	}

	pub fn persist(
		&self,
		entries: Vec<(EncodedKey, Option<CowVec<u8>>)>,
		saved_lsn: Option<Lsn>,
	) -> Result<(), ValueError> {
		match self {
			SinglePersistentTier::Sqlite(storage) => storage.persist(entries, saved_lsn),
		}
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, ValueError> {
		match self {
			SinglePersistentTier::Sqlite(storage) => storage.saved_lsn(),
		}
	}
}

#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
impl SinglePersistentTier {
	pub fn page_cache_metrics(&self) -> SinglePageCacheMetrics {
		match *self {}
	}

	pub fn persist(
		&self,
		_entries: Vec<(EncodedKey, Option<CowVec<u8>>)>,
		_saved_lsn: Option<Lsn>,
	) -> Result<(), ValueError> {
		match *self {}
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, ValueError> {
		match *self {}
	}
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl TierStorage for SinglePersistentTier {
	#[inline]
	fn get(&self, ctx: &TransactionContext, keys: &[&[u8]]) -> Result<Vec<Option<CowVec<u8>>>, ValueError> {
		match self {
			SinglePersistentTier::Sqlite(s) => s.get(ctx, keys),
		}
	}

	#[inline]
	fn get_with_tombstone(
		&self,
		ctx: &TransactionContext,
		keys: &[&[u8]],
	) -> Result<Vec<Option<Option<CowVec<u8>>>>, ValueError> {
		match self {
			SinglePersistentTier::Sqlite(s) => s.get_with_tombstone(ctx, keys),
		}
	}

	#[inline]
	fn set(&self, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError> {
		match self {
			SinglePersistentTier::Sqlite(s) => s.set(entries),
		}
	}

	#[inline]
	fn range_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match self {
			SinglePersistentTier::Sqlite(s) => s.range_next(ctx, cursor, start, end, batch_size),
		}
	}

	#[inline]
	fn range_rev_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match self {
			SinglePersistentTier::Sqlite(s) => s.range_rev_next(ctx, cursor, start, end, batch_size),
		}
	}

	#[inline]
	fn ensure_table(&self) -> Result<(), ValueError> {
		match self {
			SinglePersistentTier::Sqlite(s) => s.ensure_table(),
		}
	}

	#[inline]
	fn clear_table(&self) -> Result<(), ValueError> {
		match self {
			SinglePersistentTier::Sqlite(s) => s.clear_table(),
		}
	}
}

#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
impl TierStorage for SinglePersistentTier {
	fn get(&self, _ctx: &TransactionContext, _keys: &[&[u8]]) -> Result<Vec<Option<CowVec<u8>>>, ValueError> {
		match *self {}
	}

	fn get_with_tombstone(
		&self,
		_ctx: &TransactionContext,
		_keys: &[&[u8]],
	) -> Result<Vec<Option<Option<CowVec<u8>>>>, ValueError> {
		match *self {}
	}

	fn set(&self, _entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError> {
		match *self {}
	}

	fn range_next(
		&self,
		_ctx: &TransactionContext,
		_cursor: &mut RangeCursor,
		_start: Bound<&[u8]>,
		_end: Bound<&[u8]>,
		_batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match *self {}
	}

	fn range_rev_next(
		&self,
		_ctx: &TransactionContext,
		_cursor: &mut RangeCursor,
		_start: Bound<&[u8]>,
		_end: Bound<&[u8]>,
		_batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		match *self {}
	}

	fn ensure_table(&self) -> Result<(), ValueError> {
		match *self {}
	}

	fn clear_table(&self) -> Result<(), ValueError> {
		match *self {}
	}
}

impl TierBackend for SinglePersistentTier {}
