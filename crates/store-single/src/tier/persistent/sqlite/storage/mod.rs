// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	ops::Bound,
	sync::{
		Arc,
		atomic::{AtomicU64, AtomicUsize, Ordering},
	},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::wal::lsn::Lsn;
use reifydb_model::internal_error;
use reifydb_runtime::{
	context::transaction::TransactionContext,
	shutdown::{Shutdown, ShutdownErrors},
	sync::mutex::{Mutex, MutexGuard},
};
use reifydb_sqlite::{
	SqliteConfig, SqliteTempPathGuard,
	connection::{connect, convert_flags, resolve_db_path},
	memory::sweep_connection_cache,
	pragma,
};
use reifydb_value::{
	byte_size::ByteSize, count::Count, error::ValueError, util::cowvec::CowVec, value::duration::Duration,
};
use rusqlite::{Connection, Error, params};
use tracing::{instrument, warn};

use crate::tier::{
	RangeBatch, RangeCursor, TierBackend, TierStorage,
	persistent::{SinglePageCacheMetrics, sqlite::storage::range::trim_to_batch},
};

mod range;
mod tx;

const TABLE_NAME: &str = "entries";
const META_TABLE_NAME: &str = "single_meta";

const BUSY_TIMEOUT: Duration = Duration::from_milliseconds_const(200);

struct ReadPool {
	conns: Vec<Mutex<Option<Connection>>>,
	next: AtomicUsize,
}

impl ReadPool {
	fn acquire(&self) -> MutexGuard<'_, Option<Connection>> {
		let n = self.conns.len();
		let start = self.next.fetch_add(1, Ordering::Relaxed) % n;
		for i in 0..n {
			if let Some(guard) = self.conns[(start + i) % n].try_lock() {
				return guard;
			}
		}
		self.conns[start].lock()
	}

	fn shutdown(&self) {
		for slot in &self.conns {
			drop(slot.lock().take());
		}
	}
}

#[derive(Clone)]
pub struct SqlitePersistentStorage {
	inner: Arc<SqlitePersistentStorageInner>,
}

struct SqlitePersistentStorageInner {
	conn: Mutex<Option<Connection>>,
	readers: ReadPool,
	cache_hits: AtomicU64,
	cache_misses: AtomicU64,
}

impl SqlitePersistentStorage {
	#[instrument(name = "store::single::persistent::new", level = "debug", skip(config), fields(
		db_path = ?config.path,
		page_size = config.page_size.as_ref().map(|size| size.as_bytes())
	))]
	pub fn new(config: SqliteConfig) -> Self {
		let db_path = resolve_db_path(config.path.clone(), "persistent.db");
		let flags = convert_flags(&config.flags);

		let conn = connect(&db_path, flags).expect("Failed to connect to database");
		pragma::apply(&conn, &config).expect("Failed to configure SQLite pragmas");
		conn.busy_timeout(BUSY_TIMEOUT.to_std()).expect("Failed to set single busy timeout");

		let pool_size = config.read_pool_size.max(1) as usize;
		let mut conns = Vec::with_capacity(pool_size);
		for _ in 0..pool_size {
			let reader = connect(&db_path, flags).expect("Failed to open single read connection");
			pragma::apply_read_only(&reader, &config).expect("Failed to configure single read connection");
			reader.busy_timeout(BUSY_TIMEOUT.to_std()).expect("Failed to set single read busy timeout");
			conns.push(Mutex::new(Some(reader)));
		}

		Self {
			inner: Arc::new(SqlitePersistentStorageInner {
				conn: Mutex::new(Some(conn)),
				readers: ReadPool {
					conns,
					next: AtomicUsize::new(0),
				},
				cache_hits: AtomicU64::new(0),
				cache_misses: AtomicU64::new(0),
			}),
		}
	}

	pub fn persist(
		&self,
		entries: Vec<(EncodedKey, Option<CowVec<u8>>)>,
		saved_lsn: Option<Lsn>,
	) -> Result<(), ValueError> {
		if entries.is_empty() && saved_lsn.is_none() {
			return Ok(());
		}

		let guard = self.inner.conn.lock();
		let Some(conn) = guard.as_ref() else {
			return Err(internal_error!("Failed to persist: the persistent connection is closed"));
		};

		let tx = self.begin_tx(conn)?;
		if !entries.is_empty() {
			self.insert_with_create_table_retry(&tx, &entries)?;
		}
		if let Some(lsn) = saved_lsn {
			tx.execute_batch(&format!(
				"CREATE TABLE IF NOT EXISTS \"{META_TABLE_NAME}\" (key TEXT PRIMARY KEY, value BLOB)"
			))
			.map_err(|e| internal_error!("Failed to ensure {}: {}", META_TABLE_NAME, e))?;
			tx.execute(
				&format!("INSERT INTO \"{META_TABLE_NAME}\" (key, value) VALUES ('saved_lsn', ?1) \
					 ON CONFLICT(key) DO UPDATE SET value = excluded.value"),
				params![lsn.as_u64().to_le_bytes().to_vec()],
			)
			.map_err(|e| internal_error!("Failed to write saved_lsn {}: {}", lsn.as_u64(), e))?;
		}
		self.commit_tx(tx)
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, ValueError> {
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(internal_error!(
				"Persistent storage is shut down; refusing to report a saved lsn it cannot read"
			));
		};
		match conn.query_row(
			&format!("SELECT value FROM \"{META_TABLE_NAME}\" WHERE key = 'saved_lsn'"),
			[],
			|row| row.get::<_, Vec<u8>>(0),
		) {
			Ok(bytes) => {
				let bytes: [u8; 8] = bytes.as_slice().try_into().map_err(|_| {
					internal_error!("saved_lsn holds {} bytes, expected 8", bytes.len())
				})?;
				Ok(Some(Lsn::new(u64::from_le_bytes(bytes))))
			}
			Err(Error::QueryReturnedNoRows) => Ok(None),
			Err(e) if e.to_string().contains("no such table") => Ok(None),
			Err(e) => Err(internal_error!("Failed to read saved_lsn: {}", e)),
		}
	}

	pub fn in_memory() -> (Self, SqliteTempPathGuard) {
		let (config, guard) = SqliteConfig::in_memory();
		(Self::new(config), guard)
	}

	pub fn page_cache_metrics(&self) -> SinglePageCacheMetrics {
		let mut used = 0u64;
		let mut sampled = 0u64;
		if let Some(guard) = self.inner.conn.try_lock()
			&& let Some(conn) = guard.as_ref()
		{
			let swept = sweep_connection_cache(conn);
			self.inner.cache_hits.fetch_add(swept.hits.as_u64(), Ordering::Relaxed);
			self.inner.cache_misses.fetch_add(swept.misses.as_u64(), Ordering::Relaxed);
			used += swept.used.as_bytes();
			sampled += 1;
		}
		SinglePageCacheMetrics {
			used: ByteSize::from_bytes(used),
			hits: Count::new(self.inner.cache_hits.load(Ordering::Relaxed)),
			misses: Count::new(self.inner.cache_misses.load(Ordering::Relaxed)),
			connections_sampled: Count::new(sampled),
			connections_total: Count::new(1),
		}
	}
}

impl TierStorage for SqlitePersistentStorage {
	#[instrument(name = "store::single::persistent::get", level = "trace", skip(self, _ctx, keys), fields(keys = keys.len()))]
	fn get(&self, _ctx: &TransactionContext, keys: &[&[u8]]) -> Result<Vec<Option<CowVec<u8>>>, ValueError> {
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Ok(vec![None; keys.len()]);
		};

		let mut stmt =
			match conn.prepare_cached(&format!("SELECT value FROM \"{}\" WHERE key = ?1", TABLE_NAME)) {
				Ok(stmt) => stmt,
				Err(e) if e.to_string().contains("no such table") => return Ok(vec![None; keys.len()]),
				Err(e) => return Err(internal_error!("Failed to get: {}", e)),
			};
		keys.iter()
			.map(|key| match stmt.query_row(params![key], |row| row.get::<_, Option<Vec<u8>>>(0)) {
				Ok(value) => Ok(value.map(CowVec::new)),
				Err(Error::QueryReturnedNoRows) => Ok(None),
				Err(e) => Err(internal_error!("Failed to get: {}", e)),
			})
			.collect()
	}

	#[instrument(name = "store::single::persistent::get_with_tombstone", level = "trace", skip(self, _ctx, keys), fields(keys = keys.len()))]
	fn get_with_tombstone(
		&self,
		_ctx: &TransactionContext,
		keys: &[&[u8]],
	) -> Result<Vec<Option<Option<CowVec<u8>>>>, ValueError> {
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Ok(vec![None; keys.len()]);
		};

		let mut stmt =
			match conn.prepare_cached(&format!("SELECT value FROM \"{}\" WHERE key = ?1", TABLE_NAME)) {
				Ok(stmt) => stmt,
				Err(e) if e.to_string().contains("no such table") => return Ok(vec![None; keys.len()]),
				Err(e) => return Err(internal_error!("Failed to get_with_tombstone: {}", e)),
			};
		keys.iter()
			.map(|key| match stmt.query_row(params![key], |row| row.get::<_, Option<Vec<u8>>>(0)) {
				Ok(value) => Ok(Some(value.map(CowVec::new))),
				Err(Error::QueryReturnedNoRows) => Ok(None),
				Err(e) => Err(internal_error!("Failed to get_with_tombstone: {}", e)),
			})
			.collect()
	}

	#[instrument(name = "store::single::persistent::set", level = "debug", skip(self, entries), fields(entry_count = entries.len()))]
	fn set(&self, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError> {
		if entries.is_empty() {
			return Ok(());
		}

		let guard = self.inner.conn.lock();
		let Some(conn) = guard.as_ref() else {
			return Err(internal_error!("Failed to set: the persistent connection is closed"));
		};

		let tx = self.begin_tx(conn)?;
		self.insert_with_create_table_retry(&tx, &entries)?;
		self.commit_tx(tx)
	}

	#[instrument(name = "store::single::persistent::range_next", level = "trace", skip(self, _ctx, cursor))]
	fn range_next(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let (effective_start, end_owned) = self.forward_bounds(cursor, start, end);

		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			cursor.finish();
			return Ok(RangeBatch::empty());
		};

		let Some(entries) = self.query_forward(conn, &effective_start, &end_owned, batch_size)? else {
			cursor.finish();
			return Ok(RangeBatch::empty());
		};

		let batch = trim_to_batch(entries, batch_size);
		self.advance_forward_cursor(cursor, &batch);
		Ok(batch)
	}

	#[instrument(name = "store::single::persistent::range_rev_next", level = "trace", skip(self, _ctx, cursor))]
	fn range_rev_next(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let (start_owned, effective_end) = self.reverse_bounds(cursor, start, end);

		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			cursor.finish();
			return Ok(RangeBatch::empty());
		};

		let Some(entries) = self.query_reverse(conn, &start_owned, &effective_end, batch_size)? else {
			cursor.finish();
			return Ok(RangeBatch::empty());
		};

		let batch = trim_to_batch(entries, batch_size);
		self.advance_reverse_cursor(cursor, &batch);
		Ok(batch)
	}

	#[instrument(name = "store::single::persistent::ensure_table", level = "debug", skip(self))]
	fn ensure_table(&self) -> Result<(), ValueError> {
		let guard = self.inner.conn.lock();
		let Some(conn) = guard.as_ref() else {
			return Ok(());
		};

		conn.execute(
			&format!(
				"CREATE TABLE IF NOT EXISTS \"{}\" (
					key   BLOB NOT NULL PRIMARY KEY,
					value BLOB
				) WITHOUT ROWID",
				TABLE_NAME
			),
			[],
		)
		.map(|_| ())
		.map_err(|e| internal_error!("Failed to ensure table: {}", e))
	}

	#[instrument(name = "store::single::persistent::clear_table", level = "debug", skip(self))]
	fn clear_table(&self) -> Result<(), ValueError> {
		let guard = self.inner.conn.lock();
		let Some(conn) = guard.as_ref() else {
			return Ok(());
		};

		let result = conn.execute(&format!("DELETE FROM \"{}\"", TABLE_NAME), []);

		match result {
			Ok(_) => Ok(()),
			Err(e) if e.to_string().contains("no such table") => Ok(()),
			Err(e) => Err(internal_error!("Failed to clear table: {}", e)),
		}
	}
}

impl SqlitePersistentStorage {}

impl TierBackend for SqlitePersistentStorage {}

impl Shutdown for SqlitePersistentStorage {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("single store");
		self.inner.readers.shutdown();
		if let Some(conn) = self.inner.conn.lock().take() {
			if let Err(e) = pragma::shutdown(&conn) {
				errors.fail("sqlite close", e);
			}
			drop(conn);
		}
		errors.finish()
	}
}

#[cfg(test)]
mod tests;
