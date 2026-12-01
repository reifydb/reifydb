// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	iter::repeat_n,
	ops::Bound,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::bytes::{SHAPE_HEADER_SIZE, read_updated_at},
};
#[cfg(test)]
use reifydb_core::metrics::scan::{DeadEntries, StoredRowsRead};
use reifydb_core::{
	common::CommitVersion,
	error::diagnostic::internal::internal,
	interface::{catalog::storage::StorageId, store::EntryKind},
	key::{
		row::{StoragePartitionedRowKey, StorageRowKey},
		series::{StoragePartitionedSeriesKey, StorageSeriesKey},
	},
	metrics::scan::{record_dead_entries, record_stored_rows_read},
};
use reifydb_runtime::{
	context::transaction::TransactionContext,
	shutdown::{Shutdown, ShutdownErrors},
	sync::{
		map::Map,
		mutex::{Mutex, MutexGuard},
	},
};
use reifydb_sqlite::{SqliteConfig, SqliteTempPathGuard, pragma};
use reifydb_store::{
	coverage::cursor::Cursor,
	filter::KeyFilter,
	metrics::PageCacheMetrics,
	sqlite::{OpenMessages, open, page_cache_metrics, pool::ReadPool},
};
use reifydb_store_commit::{
	MultiVersionScope, RangeBatch, RangeCursor, RangeStop, RawEntry, TierBatch, VersionedGetResult,
};
use reifydb_value::{
	error,
	error::ValueError,
	util::cowvec::CowVec,
	value::{datetime::DateTime, row_number::RowNumber},
};
use rusqlite::{
	Connection, Error as SqliteError, Error::QueryReturnedNoRows, Row, ToSql, Transaction, TransactionBehavior,
	params_from_iter,
};
use tracing::{instrument, warn};

use super::schema::row_from_sql;
use crate::{
	filter::{ARMED_CAPACITY_KEYS, MultiKeys},
	tier::{
		TierStorage,
		persistent::{
			NarrowRangeRequest,
			sqlite::{
				entry::{
					SqliteSchema, current_table_name, current_table_name_to_entry,
					narrow_series_schema, series_schema_from_columns, sqlite_schema,
				},
				query::{
					build_chunked_upsert_sql, build_chunked_upsert_sql_keyed,
					build_chunked_upsert_sql_partitioned, build_chunked_upsert_sql_row,
					build_create_current_sql, build_create_current_sql_partitioned,
					build_create_current_sql_partitioned_series, build_create_current_sql_row,
					build_create_current_sql_series, build_current_exists_sql,
					build_current_keys_sql, build_current_keys_sql_keyed,
					build_current_keys_sql_partitioned, build_current_keys_sql_row,
					build_delete_current_sql, build_delete_current_sql_keyed,
					build_delete_current_sql_partitioned, build_delete_current_sql_row,
					build_expired_keys_sql, build_expired_keys_sql_keyed,
					build_expired_keys_sql_partitioned, build_expired_keys_sql_row,
					build_get_current_sql, build_get_current_sql_keyed,
					build_get_current_sql_partitioned, build_get_current_sql_row,
					build_max_version_sql, build_range_current_sql,
					build_range_current_sql_partitioned, build_range_current_sql_partitioned_exact,
					build_range_current_sql_partitioned_series, build_range_current_sql_row,
					build_range_current_sql_series, build_upsert_current_sql,
					build_upsert_current_sql_keyed, build_upsert_current_sql_partitioned,
					build_upsert_current_sql_row, version_from_bytes, version_to_bytes,
				},
				schema::{
					PartitionedRangeBounds, SeriesRangeBounds, partition_half_from_sql,
					partition_half_to_sql, partitioned_ident_of, partitioned_key_for,
					partitioned_range_bounds, partitioned_series_ident_of,
					partitioned_series_key_for, row_ident_of, row_key_for, row_range_bounds,
					row_to_sql, series_ident_of, series_key_for, series_range_bounds,
					series_storage_header, series_suffix_widths,
				},
				series_key::{PartitionedSeriesKeyColumns, SeriesKeyColumns, SqliteColumns},
			},
		},
	},
};

const GET_CHUNK: usize = 900;

const UPSERT_CHUNK: usize = 100;

const GET_BUCKETS: [usize; 5] = [1, 8, 64, 512, GET_CHUNK];

fn bucket_key_count(len: usize) -> usize {
	for &bucket in GET_BUCKETS.iter() {
		if len <= bucket {
			return bucket;
		}
	}
	GET_CHUNK
}

#[derive(Clone)]
pub struct SqlitePersistentStorage {
	inner: Arc<SqlitePersistentStorageInner>,
}

struct SqlitePersistentStorageInner {
	conn: Mutex<Option<Connection>>,
	readers: ReadPool,
	table_sql: Map<EntryKind, Arc<TableSql>>,
	cache_hits: AtomicU64,
	cache_misses: AtomicU64,
	filter: KeyFilter<MultiKeys>,

	written_high_water: AtomicU64,
	opened_high_water: OnceLock<u64>,
}

struct TableSql {
	table_name: String,
	schema: SqliteSchema,
	upsert_sql: String,
	chunked_upsert_sql: String,
	delete_sql: String,
	chunked_delete_sql: String,
	create_sql: String,
}

impl TableSql {
	fn build(table: EntryKind, schema: SqliteSchema) -> Self {
		let table_name = current_table_name(table);
		let (upsert_sql, chunked_upsert_sql, delete_sql, chunked_delete_sql, create_sql) = match schema {
			SqliteSchema::Blob => (
				build_upsert_current_sql(&table_name),
				build_chunked_upsert_sql(&table_name, UPSERT_CHUNK),
				build_delete_current_sql(&table_name, 1, false),
				build_delete_current_sql(&table_name, UPSERT_CHUNK, true),
				build_create_current_sql(&table_name),
			),
			SqliteSchema::Row => (
				build_upsert_current_sql_row(&table_name),
				build_chunked_upsert_sql_row(&table_name, UPSERT_CHUNK),
				build_delete_current_sql_row(&table_name, 1, false),
				build_delete_current_sql_row(&table_name, UPSERT_CHUNK, true),
				build_create_current_sql_row(&table_name),
			),
			SqliteSchema::Partitioned => (
				build_upsert_current_sql_partitioned(&table_name),
				build_chunked_upsert_sql_partitioned(&table_name, UPSERT_CHUNK),
				build_delete_current_sql_partitioned(&table_name, 1, false),
				build_delete_current_sql_partitioned(&table_name, UPSERT_CHUNK, true),
				build_create_current_sql_partitioned(&table_name),
			),
			SqliteSchema::Series | SqliteSchema::PartitionedSeries => {
				let columns = series_columns(schema);
				let create = if schema == SqliteSchema::Series {
					build_create_current_sql_series(&table_name)
				} else {
					build_create_current_sql_partitioned_series(&table_name)
				};
				(
					build_upsert_current_sql_keyed(&table_name, columns),
					build_chunked_upsert_sql_keyed(&table_name, columns, UPSERT_CHUNK),
					build_delete_current_sql_keyed(&table_name, columns, 1, false),
					build_delete_current_sql_keyed(&table_name, columns, UPSERT_CHUNK, true),
					create,
				)
			}
		};
		Self {
			table_name,
			schema,
			upsert_sql,
			chunked_upsert_sql,
			delete_sql,
			chunked_delete_sql,
			create_sql,
		}
	}
}

const OPEN_MESSAGES: OpenMessages = OpenMessages {
	connect: "Failed to connect to persistent database",
	pragmas: "Failed to configure persistent SQLite pragmas",
	busy_timeout: "Failed to set persistent busy timeout",
	read_connect: "Failed to open persistent read connection",
	read_pragmas: "Failed to configure persistent read connection",
	read_busy_timeout: "Failed to set persistent read busy timeout",
};

impl SqlitePersistentStorage {
	#[instrument(name = "store::multi::persistent::sqlite::new", level = "debug", skip(config), fields(
		db_path = ?config.path,
		page_size = config.page_size.as_ref().map(|size| size.as_bytes()),
		read_pool_size = config.read_pool_size
	))]
	pub fn new(config: SqliteConfig) -> Self {
		let (conn, readers) = open(&config, "persistent.db", &OPEN_MESSAGES);

		let filter = if any_current_row(&conn) {
			KeyFilter::<MultiKeys>::new()
		} else {
			KeyFilter::<MultiKeys>::armed(ARMED_CAPACITY_KEYS)
		};

		Self {
			inner: Arc::new(SqlitePersistentStorageInner {
				conn: Mutex::new(Some(conn)),
				readers,
				table_sql: Map::new(),
				cache_hits: AtomicU64::new(0),
				cache_misses: AtomicU64::new(0),
				filter,
				written_high_water: AtomicU64::new(0),
				opened_high_water: OnceLock::new(),
			}),
		}
	}

	pub fn persisted_high_water(&self) -> Result<CommitVersion, ValueError> {
		let opened = match self.inner.opened_high_water.get() {
			Some(opened) => *opened,
			None => {
				let probed = self.probe_high_water()?;
				*self.inner.opened_high_water.get_or_init(|| probed)
			}
		};
		Ok(CommitVersion(opened.max(self.inner.written_high_water.load(Ordering::SeqCst))))
	}

	pub fn saved_through(&self) -> Result<CommitVersion, ValueError> {
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to report a saved-through version it cannot read"
					.to_string()
			)));
		};
		match conn.query_row(r#"SELECT value FROM "multi_meta" WHERE key = 'saved_through'"#, [], |row| {
			row.get::<_, i64>(0)
		}) {
			Ok(value) => Ok(CommitVersion(
				u64::try_from(value).expect("a saved-through version is never negative"),
			)),
			Err(QueryReturnedNoRows) => Ok(CommitVersion(0)),
			Err(e) if e.to_string().contains("no such table") => Ok(CommitVersion(0)),
			Err(e) => Err(error!(internal(format!("Failed to read saved_through: {}", e)))),
		}
	}

	fn probe_high_water(&self) -> Result<u64, ValueError> {
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to probe the persisted high water, whose \
				 fallback would gate coverage materializes on a version no read ever observed"
					.to_string()
			)));
		};
		Ok(highest_current_version(conn))
	}

	fn record_written_version(&self, version: CommitVersion) {
		self.inner.written_high_water.fetch_max(version.0, Ordering::SeqCst);
	}

	pub fn filter(&self) -> &KeyFilter<MultiKeys> {
		&self.inner.filter
	}

	pub(crate) fn current_key_slice(
		&self,
		table: EntryKind,
		cursor: Option<&EncodedKey>,
		budget: usize,
	) -> Result<Vec<EncodedKey>, ValueError> {
		if budget == 0 {
			return Ok(Vec::new());
		}
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Ok(Vec::new());
		};
		let table_sql = self.table_sql(conn, table)?;
		let storage = source_storage(table);
		let limit = budget.min(i64::MAX as usize) as i64;

		let sql = match table_sql.schema {
			SqliteSchema::Blob => build_current_keys_sql(&table_sql.table_name, cursor.is_some(), limit),
			SqliteSchema::Row => build_current_keys_sql_row(&table_sql.table_name, cursor.is_some(), limit),
			SqliteSchema::Partitioned => {
				build_current_keys_sql_partitioned(&table_sql.table_name, cursor.is_some(), limit)
			}
			SqliteSchema::Series | SqliteSchema::PartitionedSeries => build_current_keys_sql_keyed(
				&table_sql.table_name,
				series_columns(table_sql.schema),
				cursor.is_some(),
				limit,
			),
		};

		let mut params: Vec<Box<dyn ToSql>> = Vec::new();
		if let Some(key) = cursor {
			match table_sql.schema {
				SqliteSchema::Blob => params.push(Box::new(key.to_vec())),
				_ => {
					let ints = key_ints(table_sql.schema, key.as_slice()).ok_or_else(|| {
						error!(internal(
							"a current-key cursor does not decode under its own table's \
							 narrow schema"
								.to_string()
						))
					})?;
					for i in ints {
						params.push(Box::new(i));
					}
				}
			}
		}

		let mut stmt = match conn.prepare_cached(&sql) {
			Ok(stmt) => stmt,
			Err(e) if e.to_string().contains("no such table") => return Ok(Vec::new()),
			Err(e) => {
				return Err(error!(internal(format!("Failed to prepare current key scan: {}", e))));
			}
		};
		let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();
		let mut rows = stmt
			.query(params_from_iter(flat))
			.map_err(|e| error!(internal(format!("Failed to scan current keys: {}", e))))?;

		let mut out = Vec::with_capacity(budget);
		while let Some(row) =
			rows.next().map_err(|e| error!(internal(format!("Failed to read current key: {}", e))))?
		{
			let returned = read_returned_key(table_sql.schema, row)
				.map_err(|e| error!(internal(format!("Failed to decode current key: {}", e))))?;
			out.push(returned.into_encoded_key(storage));
		}
		Ok(out)
	}

	pub fn page_cache_metrics(&self) -> PageCacheMetrics {
		page_cache_metrics(
			&self.inner.conn,
			&self.inner.readers,
			&self.inner.cache_hits,
			&self.inner.cache_misses,
		)
	}

	#[instrument(name = "store::multi::sqlite::conn_acquire", level = "debug", skip(self))]
	fn lock_conn(&self) -> MutexGuard<'_, Option<Connection>> {
		self.inner.conn.lock()
	}

	pub fn is_shut_down(&self) -> bool {
		self.lock_conn().is_none()
	}

	pub fn set_checkpoint_threshold(&self, frames: u32) {
		let guard = self.lock_conn();
		if let Some(conn) = guard.as_ref()
			&& let Err(e) = conn.pragma_update(None, "wal_autocheckpoint", frames)
		{
			warn!(error = %e, "failed to update wal_autocheckpoint pragma");
		}
	}

	pub fn in_memory() -> (Self, SqliteTempPathGuard) {
		let (config, guard) = SqliteConfig::in_memory();
		(Self::new(config), guard)
	}

	fn table_sql(&self, conn: &Connection, table: EntryKind) -> Result<Arc<TableSql>, ValueError> {
		if let Some(cached) = self.inner.table_sql.get(&table) {
			return Ok(cached);
		}
		let built = Arc::new(TableSql::build(table, resolve_schema(conn, table)?));
		self.inner.table_sql.insert(table, built.clone());
		Ok(built)
	}

	pub fn count_current(&self, table: EntryKind) -> Result<u64, ValueError> {
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Ok(0);
		};
		let table_sql = self.table_sql(conn, table)?;
		let sql = format!("SELECT COUNT(*) FROM \"{}\"", table_sql.table_name);
		match conn.query_row(&sql, [], |row| row.get::<_, i64>(0)) {
			Ok(c) => Ok(c as u64),
			Err(e) if e.to_string().contains("no such table") => Ok(0),
			Err(e) => Err(error!(internal(format!("Failed to count persistent current: {}", e)))),
		}
	}

	pub fn list_current_entries(&self) -> Result<Vec<EntryKind>, ValueError> {
		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Ok(Vec::new());
		};
		let mut stmt = conn
			.prepare_cached(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
			)
			.map_err(|e| error!(internal(format!("Failed to prepare table listing: {}", e))))?;
		let names = stmt
			.query_map([], |row| row.get::<_, String>(0))
			.map_err(|e| error!(internal(format!("Failed to list current tables: {}", e))))?;
		let mut out = Vec::new();
		for name in names {
			let name = name.map_err(|e| error!(internal(format!("Failed to read table name: {}", e))))?;
			if let Some(kind) = current_table_name_to_entry(&name) {
				out.push(kind);
			}
		}
		Ok(out)
	}

	pub fn expired_keys(
		&self,
		table: EntryKind,
		floor: DateTime,
		cursor: Option<(DateTime, &[u8])>,
		limit: usize,
	) -> Result<Vec<(EncodedKey, DateTime)>, ValueError> {
		if limit == 0 {
			return Ok(Vec::new());
		}
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Ok(Vec::new());
		};
		let table_sql = self.table_sql(conn, table)?;
		let storage = source_storage(table);
		let limit = limit.min(i64::MAX as usize);
		let sql = match table_sql.schema {
			SqliteSchema::Blob => build_expired_keys_sql(&table_sql.table_name, cursor.is_some(), limit),
			SqliteSchema::Row => build_expired_keys_sql_row(&table_sql.table_name, cursor.is_some(), limit),
			SqliteSchema::Partitioned => {
				build_expired_keys_sql_partitioned(&table_sql.table_name, cursor.is_some(), limit)
			}
			SqliteSchema::Series | SqliteSchema::PartitionedSeries => build_expired_keys_sql_keyed(
				&table_sql.table_name,
				series_columns(table_sql.schema),
				cursor.is_some(),
				limit,
			),
		};
		let mut stmt = match conn.prepare_cached(&sql) {
			Ok(stmt) => stmt,
			Err(e) if e.to_string().contains("no such table") => return Ok(Vec::new()),
			Err(e) => {
				return Err(error!(internal(format!(
					"Failed to prepare expired keys for {}: {}",
					table_sql.table_name, e
				))));
			}
		};
		let mut params: Vec<Box<dyn ToSql>> = vec![Box::new(floor.to_nanos())];
		if let Some((at, key)) = cursor {
			params.push(Box::new(at.to_nanos()));
			match table_sql.schema {
				SqliteSchema::Blob => params.push(Box::new(key.to_vec())),
				_ => {
					let ints = key_ints(table_sql.schema, key).ok_or_else(|| {
						error!(internal(
							"an expired-keys cursor does not decode under its own \
							 table's narrow schema"
								.to_string()
						))
					})?;
					for i in ints {
						params.push(Box::new(i));
					}
				}
			}
		}
		let key_columns = table_sql.schema.key_column_count();
		let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();
		let rows = match stmt.query_map(params_from_iter(flat), |row| {
			let returned = read_returned_key(table_sql.schema, row)?;
			let nanos: i64 = row.get(key_columns)?;
			Ok((returned, DateTime::from_nanos(nanos)))
		}) {
			Ok(rows) => rows,
			Err(e) if e.to_string().contains("no such table") => return Ok(Vec::new()),
			Err(e) => {
				return Err(error!(internal(format!(
					"Failed to scan expired keys from {}: {}",
					table_sql.table_name, e
				))));
			}
		};
		let mut out = Vec::new();
		for row in rows {
			let (returned, at) = row.map_err(|e| {
				error!(internal(format!(
					"Failed to read expired key from {}: {}",
					table_sql.table_name, e
				)))
			})?;
			out.push((returned.into_encoded_key(storage), at));
		}
		Ok(out)
	}

	fn upsert_entries_collecting_accepted(
		&self,
		tx: &Transaction,
		table: EntryKind,
		table_sql: &TableSql,
		version: CommitVersion,
		entries: &[(EncodedKey, Option<CowVec<u8>>)],
		accepted: &mut Vec<EncodedKey>,
	) -> Result<(), ValueError> {
		self.record_written_version(version);
		let new_version_bytes = version_to_bytes(version);
		let mut chunk_stmt = tx
			.prepare_cached(&table_sql.chunked_upsert_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare chunked persistent upsert: {}", e))))?;
		let mut single_stmt = tx
			.prepare_cached(&table_sql.upsert_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare persistent upsert: {}", e))))?;

		let mut sets: Vec<&(EncodedKey, Option<CowVec<u8>>)> = Vec::with_capacity(entries.len());
		let mut removals: Vec<&EncodedKey> = Vec::new();
		for entry in entries {
			if entry.1.is_some() {
				sets.push(entry);
			} else {
				removals.push(&entry.0);
			}
		}

		let storage = source_storage(table);
		let key_columns = table_sql.schema.key_column_count();

		let mut chunks = sets.chunks_exact(UPSERT_CHUNK);
		for chunk in chunks.by_ref() {
			self.inner.filter.add_many(chunk.iter().map(|(key, _)| (table, key)));
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(chunk.len() * (key_columns + 3));
			for (key, value) in chunk.iter().copied() {
				push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
				boxed.push(Box::new(new_version_bytes.to_vec()));
				boxed.push(Box::new(value.as_ref().map(|v| v.as_slice().to_vec())));
				boxed.push(Box::new(expiry_stamp(table, value.as_ref()).map(|at| at.to_nanos())));
			}
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let returned = chunk_stmt
				.query_map(params_from_iter(flat), |row| read_returned_key(table_sql.schema, row))
				.map_err(|e| error!(internal(format!("Failed to upsert persistent rows: {}", e))))?;
			for key in returned {
				let key = key
					.map_err(|e| {
						error!(internal(format!(
							"Failed to read accepted persistent key: {}",
							e
						)))
					})?
					.into_encoded_key(storage);
				accepted.push(key);
			}
		}

		self.inner.filter.add_many(chunks.remainder().iter().map(|(key, _)| (table, key)));
		for (key, value) in chunks.remainder().iter().copied() {
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(key_columns + 3);
			push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
			boxed.push(Box::new(new_version_bytes.to_vec()));
			boxed.push(Box::new(value.as_ref().map(|v| v.as_slice().to_vec())));
			boxed.push(Box::new(expiry_stamp(table, value.as_ref()).map(|at| at.to_nanos())));
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let affected = single_stmt
				.execute(params_from_iter(flat))
				.map_err(|e| error!(internal(format!("Failed to upsert persistent row: {}", e))))?;
			if affected > 0 {
				accepted.push(key.clone());
			}
		}

		self.delete_entries_collecting_accepted(tx, table, table_sql, &new_version_bytes, &removals, accepted)?;

		Ok(())
	}

	fn delete_entries_collecting_accepted(
		&self,
		tx: &Transaction,
		table: EntryKind,
		table_sql: &TableSql,
		version_bytes: &[u8],
		removals: &[&EncodedKey],
		accepted: &mut Vec<EncodedKey>,
	) -> Result<(), ValueError> {
		if removals.is_empty() {
			return Ok(());
		}
		let mut chunk_stmt = tx
			.prepare_cached(&table_sql.chunked_delete_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare chunked persistent delete: {}", e))))?;
		let mut single_stmt = tx
			.prepare_cached(&table_sql.delete_sql)
			.map_err(|e| error!(internal(format!("Failed to prepare persistent delete: {}", e))))?;

		let storage = source_storage(table);
		let key_columns = table_sql.schema.key_column_count();

		let mut chunks = removals.chunks_exact(UPSERT_CHUNK);
		for chunk in chunks.by_ref() {
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(chunk.len() * key_columns + 1);
			for key in chunk.iter() {
				push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
			}
			boxed.push(Box::new(version_bytes.to_vec()));
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let returned = chunk_stmt
				.query_map(params_from_iter(flat), |row| read_returned_key(table_sql.schema, row))
				.map_err(|e| error!(internal(format!("Failed to delete persistent rows: {}", e))))?;
			for key in returned {
				let key = key
					.map_err(|e| {
						error!(internal(format!(
							"Failed to read deleted persistent key: {}",
							e
						)))
					})?
					.into_encoded_key(storage);
				accepted.push(key);
			}
		}

		for key in chunks.remainder().iter().copied() {
			let mut boxed: Vec<Box<dyn ToSql>> = Vec::with_capacity(key_columns + 1);
			push_key_params(table_sql.schema, key.as_slice(), &mut boxed)?;
			boxed.push(Box::new(version_bytes.to_vec()));
			let flat: Vec<&dyn ToSql> = boxed.iter().map(|p| p.as_ref()).collect();
			let affected = single_stmt
				.execute(params_from_iter(flat))
				.map_err(|e| error!(internal(format!("Failed to delete persistent row: {}", e))))?;
			if affected > 0 {
				accepted.push((*key).clone());
			}
		}

		Ok(())
	}

	#[instrument(name = "store::multi::persistent::sqlite::set", level = "debug", skip(self, batches), fields(table_count = batches.len(), version = version.0))]
	pub fn set_collecting_accepted(
		&self,
		version: CommitVersion,
		batches: TierBatch,
	) -> Result<Vec<EncodedKey>, ValueError> {
		let mut accepted = Vec::new();
		if batches.is_empty() {
			return Ok(accepted);
		}

		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Ok(accepted);
		};
		let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| error!(internal(format!("Failed to start persistent transaction: {}", e))))?;

		for (table, entries) in batches {
			let table_sql = self.table_sql(&tx, table)?;
			Self::create_table_if_needed(&tx, &table_sql.create_sql)
				.map_err(|e| error!(internal(format!("Failed to ensure persistent table: {}", e))))?;

			self.upsert_entries_collecting_accepted(
				&tx,
				table,
				&table_sql,
				version,
				&entries,
				&mut accepted,
			)?;
		}

		tx.commit().map_err(|e| error!(internal(format!("Failed to commit persistent transaction: {}", e))))?;
		Ok(accepted)
	}

	#[instrument(name = "store::multi::persistent::sqlite::persist_sweep", level = "debug", skip(self, batches), fields(batch_count = batches.len()))]
	pub fn persist_sweep(
		&self,
		batches: Vec<(CommitVersion, TierBatch)>,
		saved_through: Option<CommitVersion>,
	) -> Result<Vec<EncodedKey>, ValueError> {
		let mut accepted = Vec::new();
		if saved_through.is_none() && batches.iter().all(|(_, batch)| batch.is_empty()) {
			return Ok(accepted);
		}

		let guard = self.lock_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to acknowledge a flush sweep whose \
				 writes would then be dropped from the commit buffer unpersisted"
					.to_string()
			)));
		};
		let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
			.map_err(|e| error!(internal(format!("Failed to start persistent transaction: {}", e))))?;

		let mut ensured: HashSet<EntryKind> = HashSet::new();
		for (version, batch) in batches {
			for (table, entries) in batch {
				let table_sql = self.table_sql(&tx, table)?;
				if ensured.insert(table) {
					Self::create_table_if_needed(&tx, &table_sql.create_sql).map_err(|e| {
						error!(internal(format!("Failed to ensure persistent table: {}", e)))
					})?;
				}

				self.upsert_entries_collecting_accepted(
					&tx,
					table,
					&table_sql,
					version,
					&entries,
					&mut accepted,
				)?;
			}
		}
		if let Some(version) = saved_through {
			write_saved_through(&tx, version)?;
		}

		tx.commit().map_err(|e| error!(internal(format!("Failed to commit persistent transaction: {}", e))))?;
		Ok(accepted)
	}

	fn create_table_if_needed(conn: &Connection, create_sql: &str) -> Result<(), SqliteError> {
		conn.execute_batch(create_sql)?;
		Ok(())
	}

	pub(crate) fn range_chunk_row(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StorageRowKey>,
		req: NarrowRangeRequest<'_, StorageRowKey>,
	) -> Result<RangeBatch<StorageRowKey>, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to report a range chunk exhausted \
				 having read nothing, which hands the caller a short scan reported as a \
				 complete one"
					.to_string()
			)));
		};
		let table_sql = self.table_sql(conn, req.table)?;

		let version_bytes = version_to_bytes(req.scope.read()).to_vec();
		let limit_i64 = req.batch_size as i64;

		let to_sql_bound = |bound: Bound<&StorageRowKey>| match bound {
			Bound::Included(key) => Bound::Included(row_to_sql(key.row().0)),
			Bound::Excluded(key) => Bound::Excluded(row_to_sql(key.row().0)),
			Bound::Unbounded => Bound::Unbounded,
		};
		let lower = to_sql_bound(req.start);
		let upper = to_sql_bound(req.end);
		let (lower, upper) = resume_bounds(
			lower,
			upper,
			cursor.last_key().map(|key| row_to_sql(key.row().0)),
			req.descending,
		);

		let sql = build_range_current_sql_row(
			&table_sql.table_name,
			bound_shape_of(&lower),
			bound_shape_of(&upper),
			req.descending,
			limit_i64,
		);
		let mut stmt = match conn.prepare_cached(&sql) {
			Ok(s) => s,
			Err(e) if e.to_string().contains("no such table") => {
				cursor.finish_with(RangeStop::AbsentTable);
				return Ok(RangeBatch::empty());
			}
			Err(e) => {
				return Err(error!(internal(format!("Failed to prepare persistent range: {}", e))));
			}
		};

		let mut params: Vec<Box<dyn ToSql>> = Vec::new();
		if let Some(v) = bound_value(lower) {
			params.push(Box::new(v));
		}
		if let Some(v) = bound_value(upper) {
			params.push(Box::new(v));
		}
		params.push(Box::new(version_bytes));
		let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();

		let raw: Vec<RawEntry<StorageRowKey>> = match stmt.query_map(params_from_iter(flat), |row| {
			let r: i64 = row.get(0)?;
			let version_blob: Vec<u8> = row.get(1)?;
			let value: Option<Vec<u8>> = row.get(2)?;
			Ok(RawEntry {
				key: StorageRowKey::new(RowNumber(row_from_sql(r))),
				version: version_from_bytes(&version_blob),
				value: value.map(CowVec::new),
			})
		}) {
			Ok(rows) => rows
				.collect::<Result<Vec<_>, SqliteError>>()
				.map_err(|e| error!(internal(format!("Failed to read persistent row: {}", e))))?,
			Err(e) if e.to_string().contains("no such table") => {
				cursor.finish_with(RangeStop::AbsentTable);
				return Ok(RangeBatch::empty());
			}
			Err(e) => {
				return Err(error!(internal(format!("Failed to scan persistent range: {}", e))));
			}
		};

		record_stored_rows_read(raw.len() as u64);
		record_dead_entries(raw.iter().filter(|e| e.value.is_none()).count() as u64);
		let has_more = raw.len() == req.batch_size;
		if let Some(last) = raw.last() {
			cursor.advance(last.key);
		}
		if !has_more {
			cursor.finish_with(RangeStop::Scanned);
		}
		Ok(RangeBatch {
			entries: raw,
			has_more,
		})
	}

	pub(crate) fn range_chunk_partitioned(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StoragePartitionedRowKey>,
		req: NarrowRangeRequest<'_, StoragePartitionedRowKey>,
	) -> Result<RangeBatch<StoragePartitionedRowKey>, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to report a range chunk exhausted \
				 having read nothing, which hands the caller a short scan reported as a \
				 complete one"
					.to_string()
			)));
		};
		let table_sql = self.table_sql(conn, req.table)?;

		let version_bytes = version_to_bytes(req.scope.read()).to_vec();
		let limit_i64 = req.batch_size as i64;

		let to_sql_bound = |bound: Bound<&StoragePartitionedRowKey>| match bound {
			Bound::Included(key) => Bound::Included(partitioned_triple(key)),
			Bound::Excluded(key) => Bound::Excluded(partitioned_triple(key)),
			Bound::Unbounded => Bound::Unbounded,
		};
		let lower = to_sql_bound(req.start);
		let upper = to_sql_bound(req.end);
		let (lower, upper) =
			resume_bounds(lower, upper, cursor.last_key().map(partitioned_triple), req.descending);

		let sql = build_range_current_sql_partitioned(
			&table_sql.table_name,
			bound_shape_of(&lower),
			bound_shape_of(&upper),
			req.descending,
			limit_i64,
		);
		let mut stmt = match conn.prepare_cached(&sql) {
			Ok(s) => s,
			Err(e) if e.to_string().contains("no such table") => {
				cursor.finish_with(RangeStop::AbsentTable);
				return Ok(RangeBatch::empty());
			}
			Err(e) => {
				return Err(error!(internal(format!("Failed to prepare persistent range: {}", e))));
			}
		};

		let mut params: Vec<Box<dyn ToSql>> = Vec::new();
		if let Some((hi, lo, row)) = bound_value(lower) {
			params.push(Box::new(hi));
			params.push(Box::new(lo));
			params.push(Box::new(row));
		}
		if let Some((hi, lo, row)) = bound_value(upper) {
			params.push(Box::new(hi));
			params.push(Box::new(lo));
			params.push(Box::new(row));
		}
		params.push(Box::new(version_bytes));
		let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();

		let raw: Vec<RawEntry<StoragePartitionedRowKey>> = match stmt.query_map(params_from_iter(flat), |row| {
			let hi: i64 = row.get(0)?;
			let lo: i64 = row.get(1)?;
			let r: i64 = row.get(2)?;
			let version_blob: Vec<u8> = row.get(3)?;
			let value: Option<Vec<u8>> = row.get(4)?;
			Ok(RawEntry {
				key: StoragePartitionedRowKey::from_halves(
					partition_half_from_sql(hi),
					partition_half_from_sql(lo),
					RowNumber(row_from_sql(r)),
				),
				version: version_from_bytes(&version_blob),
				value: value.map(CowVec::new),
			})
		}) {
			Ok(rows) => rows
				.collect::<Result<Vec<_>, SqliteError>>()
				.map_err(|e| error!(internal(format!("Failed to read persistent row: {}", e))))?,
			Err(e) if e.to_string().contains("no such table") => {
				cursor.finish_with(RangeStop::AbsentTable);
				return Ok(RangeBatch::empty());
			}
			Err(e) => {
				return Err(error!(internal(format!("Failed to scan persistent range: {}", e))));
			}
		};

		record_stored_rows_read(raw.len() as u64);
		record_dead_entries(raw.iter().filter(|e| e.value.is_none()).count() as u64);
		let has_more = raw.len() == req.batch_size;
		if let Some(last) = raw.last() {
			cursor.advance(last.key);
		}
		if !has_more {
			cursor.finish_with(RangeStop::Scanned);
		}
		Ok(RangeBatch {
			entries: raw,
			has_more,
		})
	}

	pub(crate) fn range_chunk_series(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StorageSeriesKey>,
		req: NarrowRangeRequest<'_, StorageSeriesKey>,
	) -> Result<RangeBatch<StorageSeriesKey>, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to report a range chunk exhausted \
				 having read nothing, which hands the caller a short scan reported as a \
				 complete one"
					.to_string()
			)));
		};
		let table_sql = self.table_sql(conn, req.table)?;

		let version_bytes = version_to_bytes(req.scope.read()).to_vec();
		let limit_i64 = req.batch_size as i64;

		let to_sql_bound = |bound: Bound<&StorageSeriesKey>| match bound {
			Bound::Included(key) => Bound::Included(series_triple(key)),
			Bound::Excluded(key) => Bound::Excluded(series_triple(key)),
			Bound::Unbounded => Bound::Unbounded,
		};
		let lower = to_sql_bound(req.start);
		let upper = to_sql_bound(req.end);
		let (lower, upper) = resume_bounds(lower, upper, cursor.last_key().map(series_triple), req.descending);

		let sql = build_range_current_sql_series(
			&table_sql.table_name,
			bound_shape_of(&lower),
			bound_shape_of(&upper),
			req.descending,
			limit_i64,
		);
		let mut stmt = match conn.prepare_cached(&sql) {
			Ok(s) => s,
			Err(e) if e.to_string().contains("no such table") => {
				cursor.finish_with(RangeStop::AbsentTable);
				return Ok(RangeBatch::empty());
			}
			Err(e) => {
				return Err(error!(internal(format!("Failed to prepare persistent range: {}", e))));
			}
		};

		let mut params: Vec<Box<dyn ToSql>> = Vec::new();
		for triple in [bound_value(lower), bound_value(upper)].into_iter().flatten() {
			params.push(Box::new(triple.0));
			params.push(Box::new(triple.1));
			params.push(Box::new(triple.2));
		}
		params.push(Box::new(version_bytes));
		let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();

		let raw: Vec<RawEntry<StorageSeriesKey>> = match stmt.query_map(params_from_iter(flat), |row| {
			let variant_tag: i64 = row.get(0)?;
			let key: i64 = row.get(1)?;
			let sequence: i64 = row.get(2)?;
			let version_blob: Vec<u8> = row.get(3)?;
			let value: Option<Vec<u8>> = row.get(4)?;
			Ok(RawEntry {
				key: StorageSeriesKey::from_sql_columns(SeriesKeyColumns {
					variant_tag,
					key,
					sequence,
				}),
				version: version_from_bytes(&version_blob),
				value: value.map(CowVec::new),
			})
		}) {
			Ok(rows) => rows
				.collect::<Result<Vec<_>, SqliteError>>()
				.map_err(|e| error!(internal(format!("Failed to read persistent row: {}", e))))?,
			Err(e) if e.to_string().contains("no such table") => {
				cursor.finish_with(RangeStop::AbsentTable);
				return Ok(RangeBatch::empty());
			}
			Err(e) => {
				return Err(error!(internal(format!("Failed to scan persistent range: {}", e))));
			}
		};

		record_stored_rows_read(raw.len() as u64);
		record_dead_entries(raw.iter().filter(|e| e.value.is_none()).count() as u64);
		let has_more = raw.len() == req.batch_size;
		if let Some(last) = raw.last() {
			cursor.advance(last.key);
		}
		if !has_more {
			cursor.finish_with(RangeStop::Scanned);
		}
		Ok(RangeBatch {
			entries: raw,
			has_more,
		})
	}

	pub(crate) fn range_chunk_partitioned_series(
		&self,
		_ctx: &TransactionContext,
		cursor: &mut Cursor<RangeStop, StoragePartitionedSeriesKey>,
		req: NarrowRangeRequest<'_, StoragePartitionedSeriesKey>,
	) -> Result<RangeBatch<StoragePartitionedSeriesKey>, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to report a range chunk exhausted \
				 having read nothing, which hands the caller a short scan reported as a \
				 complete one"
					.to_string()
			)));
		};
		let table_sql = self.table_sql(conn, req.table)?;

		let version_bytes = version_to_bytes(req.scope.read()).to_vec();
		let limit_i64 = req.batch_size as i64;

		let to_sql_bound = |bound: Bound<&StoragePartitionedSeriesKey>| match bound {
			Bound::Included(key) => Bound::Included(partitioned_series_columns(key)),
			Bound::Excluded(key) => Bound::Excluded(partitioned_series_columns(key)),
			Bound::Unbounded => Bound::Unbounded,
		};
		let lower = to_sql_bound(req.start);
		let upper = to_sql_bound(req.end);
		let (lower, upper) =
			resume_bounds(lower, upper, cursor.last_key().map(partitioned_series_columns), req.descending);

		let sql = build_range_current_sql_partitioned_series(
			&table_sql.table_name,
			bound_shape_of(&lower),
			bound_shape_of(&upper),
			req.descending,
			limit_i64,
		);
		let mut stmt = match conn.prepare_cached(&sql) {
			Ok(s) => s,
			Err(e) if e.to_string().contains("no such table") => {
				cursor.finish_with(RangeStop::AbsentTable);
				return Ok(RangeBatch::empty());
			}
			Err(e) => {
				return Err(error!(internal(format!("Failed to prepare persistent range: {}", e))));
			}
		};

		let mut params: Vec<Box<dyn ToSql>> = Vec::new();
		for columns in [bound_value(lower), bound_value(upper)].into_iter().flatten() {
			params.push(Box::new(columns.0));
			params.push(Box::new(columns.1));
			params.push(Box::new(columns.2));
			params.push(Box::new(columns.3));
			params.push(Box::new(columns.4));
		}
		params.push(Box::new(version_bytes));
		let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();

		let raw: Vec<RawEntry<StoragePartitionedSeriesKey>> =
			match stmt.query_map(params_from_iter(flat), |row| {
				let partition_hi: i64 = row.get(0)?;
				let partition_lo: i64 = row.get(1)?;
				let variant_tag: i64 = row.get(2)?;
				let key: i64 = row.get(3)?;
				let sequence: i64 = row.get(4)?;
				let version_blob: Vec<u8> = row.get(5)?;
				let value: Option<Vec<u8>> = row.get(6)?;
				Ok(RawEntry {
					key: StoragePartitionedSeriesKey::from_sql_columns(
						PartitionedSeriesKeyColumns {
							partition_hi,
							partition_lo,
							variant_tag,
							key,
							sequence,
						},
					),
					version: version_from_bytes(&version_blob),
					value: value.map(CowVec::new),
				})
			}) {
				Ok(rows) => rows.collect::<Result<Vec<_>, SqliteError>>().map_err(|e| {
					error!(internal(format!("Failed to read persistent row: {}", e)))
				})?,
				Err(e) if e.to_string().contains("no such table") => {
					cursor.finish_with(RangeStop::AbsentTable);
					return Ok(RangeBatch::empty());
				}
				Err(e) => {
					return Err(error!(internal(format!(
						"Failed to scan persistent range: {}",
						e
					))));
				}
			};

		record_stored_rows_read(raw.len() as u64);
		record_dead_entries(raw.iter().filter(|e| e.value.is_none()).count() as u64);
		let has_more = raw.len() == req.batch_size;
		if let Some(last) = raw.last() {
			cursor.advance(last.key);
		}
		if !has_more {
			cursor.finish_with(RangeStop::Scanned);
		}
		Ok(RangeBatch {
			entries: raw,
			has_more,
		})
	}

	fn range_chunk(&self, cursor: &mut RangeCursor, req: RangeChunkRequest<'_>) -> Result<RangeBatch, ValueError> {
		if cursor.is_exhausted() {
			return Ok(RangeBatch::empty());
		}

		let storage = source_storage(req.table);
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to report a range chunk exhausted \
				 having read nothing, which hands the caller a short scan reported as a \
				 complete one"
					.to_string()
			)));
		};
		let table_sql = self.table_sql(conn, req.table)?;

		let version_bytes = version_to_bytes(req.scope.read()).to_vec();
		let limit_i64 = req.batch_size as i64;

		let raw: Vec<RawEntry> = match table_sql.schema {
			SqliteSchema::Blob => {
				let (start, end) = resume_bounds(
					req.start.map(<[u8]>::to_vec),
					req.end.map(<[u8]>::to_vec),
					cursor.last_key().map(|k| k.as_slice().to_vec()),
					req.descending,
				);
				let sql = build_range_current_sql(
					&table_sql.table_name,
					bound_shape_of(&start),
					bound_shape_of(&end),
					req.descending,
					limit_i64,
				);
				let mut stmt = match conn.prepare_cached(&sql) {
					Ok(s) => s,
					Err(e) if e.to_string().contains("no such table") => {
						cursor.finish_with(RangeStop::AbsentTable);
						return Ok(RangeBatch::empty());
					}
					Err(e) => {
						return Err(error!(internal(format!(
							"Failed to prepare persistent range: {}",
							e
						))));
					}
				};
				let mut params: Vec<Box<dyn ToSql>> = Vec::new();
				for bound in [bound_value_ref(&start), bound_value_ref(&end)].into_iter().flatten() {
					params.push(Box::new(bound.clone()));
				}
				params.push(Box::new(version_bytes.clone()));
				match stmt.query_map(params_from_iter(params), |row| {
					let key: Vec<u8> = row.get(0)?;
					let version_blob: Vec<u8> = row.get(1)?;
					let value: Option<Vec<u8>> = row.get(2)?;
					Ok(RawEntry {
						key: EncodedKey::new(key),
						version: version_from_bytes(&version_blob),
						value: value.map(CowVec::new),
					})
				}) {
					Ok(rows) => rows.collect::<Result<Vec<_>, SqliteError>>().map_err(|e| {
						error!(internal(format!("Failed to read persistent row: {}", e)))
					})?,
					Err(e) if e.to_string().contains("no such table") => {
						cursor.finish_with(RangeStop::AbsentTable);
						return Ok(RangeBatch::empty());
					}
					Err(e) => {
						return Err(error!(internal(format!(
							"Failed to scan persistent range: {}",
							e
						))));
					}
				}
			}
			SqliteSchema::Row => {
				let bounds = row_range_bounds(req.start, req.end);
				let last_row =
					cursor.last_key()
						.map(|k| {
							row_ident_of(k.as_slice())
								.map(|ident| row_to_sql(ident.row().0))
								.ok_or_else(|| {
									error!(internal("a range cursor does not decode as a RowKey".to_string()))
								})
						})
						.transpose()?;
				let (lower, upper) =
					resume_bounds(bounds.lower, bounds.upper, last_row, req.descending);
				let sql = build_range_current_sql_row(
					&table_sql.table_name,
					bound_shape_of(&lower),
					bound_shape_of(&upper),
					req.descending,
					limit_i64,
				);
				let mut stmt = match conn.prepare_cached(&sql) {
					Ok(s) => s,
					Err(e) if e.to_string().contains("no such table") => {
						cursor.finish_with(RangeStop::AbsentTable);
						return Ok(RangeBatch::empty());
					}
					Err(e) => {
						return Err(error!(internal(format!(
							"Failed to prepare persistent range: {}",
							e
						))));
					}
				};
				let mut params: Vec<Box<dyn ToSql>> = Vec::new();
				if let Some(v) = bound_value(lower) {
					params.push(Box::new(v));
				}
				if let Some(v) = bound_value(upper) {
					params.push(Box::new(v));
				}
				params.push(Box::new(version_bytes.clone()));
				let storage_id = storage.expect("row schema entry kinds always carry a storage id");
				let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();
				match stmt.query_map(params_from_iter(flat), |row| {
					let r: i64 = row.get(0)?;
					let version_blob: Vec<u8> = row.get(1)?;
					let value: Option<Vec<u8>> = row.get(2)?;
					Ok(RawEntry {
						key: row_key_for(storage_id, r),
						version: version_from_bytes(&version_blob),
						value: value.map(CowVec::new),
					})
				}) {
					Ok(rows) => rows.collect::<Result<Vec<_>, SqliteError>>().map_err(|e| {
						error!(internal(format!("Failed to read persistent row: {}", e)))
					})?,
					Err(e) if e.to_string().contains("no such table") => {
						cursor.finish_with(RangeStop::AbsentTable);
						return Ok(RangeBatch::empty());
					}
					Err(e) => {
						return Err(error!(internal(format!(
							"Failed to scan persistent range: {}",
							e
						))));
					}
				}
			}
			SqliteSchema::Partitioned => {
				let bounds = partitioned_range_bounds(req.start, req.end);
				let storage_id =
					storage.expect("partitioned schema entry kinds always carry a storage id");
				match bounds {
					PartitionedRangeBounds::ExactPartition {
						partition_hi,
						partition_lo,
						lower_row,
						upper_row,
					} => {
						let last_row = cursor
							.last_key()
							.map(|k| {
								partitioned_ident_of(k.as_slice())
									.map(|ident| row_to_sql(ident.row().0))
									.ok_or_else(|| {
										error!(internal(
											"a range cursor does not decode as a \
											 PartitionedRowKey"
												.to_string()
										))
									})
							})
							.transpose()?;
						let (lower_row, upper_row) =
							resume_bounds(lower_row, upper_row, last_row, req.descending);
						let sql = build_range_current_sql_partitioned_exact(
							&table_sql.table_name,
							bound_shape_of(&lower_row),
							bound_shape_of(&upper_row),
							req.descending,
							limit_i64,
						);
						let mut stmt = match conn.prepare_cached(&sql) {
							Ok(s) => s,
							Err(e) if e.to_string().contains("no such table") => {
								cursor.finish_with(RangeStop::AbsentTable);
								return Ok(RangeBatch::empty());
							}
							Err(e) => {
								return Err(error!(internal(format!(
									"Failed to prepare persistent range: {}",
									e
								))));
							}
						};
						let mut params: Vec<Box<dyn ToSql>> =
							vec![Box::new(partition_hi), Box::new(partition_lo)];
						if let Some(v) = bound_value(lower_row) {
							params.push(Box::new(v));
						}
						if let Some(v) = bound_value(upper_row) {
							params.push(Box::new(v));
						}
						params.push(Box::new(version_bytes.clone()));
						let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();
						match stmt.query_map(params_from_iter(flat), |row| {
							let hi: i64 = row.get(0)?;
							let lo: i64 = row.get(1)?;
							let r: i64 = row.get(2)?;
							let version_blob: Vec<u8> = row.get(3)?;
							let value: Option<Vec<u8>> = row.get(4)?;
							Ok(RawEntry {
								key: partitioned_key_for(storage_id, hi, lo, r),
								version: version_from_bytes(&version_blob),
								value: value.map(CowVec::new),
							})
						}) {
							Ok(rows) => rows
								.collect::<Result<Vec<_>, SqliteError>>()
								.map_err(|e| {
									error!(internal(format!(
										"Failed to read persistent row: {}",
										e
									)))
								})?,
							Err(e) if e.to_string().contains("no such table") => {
								cursor.finish_with(RangeStop::AbsentTable);
								return Ok(RangeBatch::empty());
							}
							Err(e) => {
								return Err(error!(internal(format!(
									"Failed to scan persistent range: {}",
									e
								))));
							}
						}
					}
					PartitionedRangeBounds::Open {
						lower,
						upper,
					} => {
						let last_triple =
							cursor.last_key()
								.map(|k| {
									partitioned_ident_of(k.as_slice())
										.map(|ident| {
											(
											partition_half_to_sql(ident.partition_hi()),
											partition_half_to_sql(ident.partition_lo()),
											row_to_sql(ident.row().0),
										)
										})
										.ok_or_else(|| {
											error!(internal(
											"a range cursor does not decode as a \
											 PartitionedRowKey"
												.to_string()
										))
										})
								})
								.transpose()?;
						let (lower, upper) =
							resume_bounds(lower, upper, last_triple, req.descending);
						let sql = build_range_current_sql_partitioned(
							&table_sql.table_name,
							bound_shape_of(&lower),
							bound_shape_of(&upper),
							req.descending,
							limit_i64,
						);
						let mut stmt = match conn.prepare_cached(&sql) {
							Ok(s) => s,
							Err(e) if e.to_string().contains("no such table") => {
								cursor.finish_with(RangeStop::AbsentTable);
								return Ok(RangeBatch::empty());
							}
							Err(e) => {
								return Err(error!(internal(format!(
									"Failed to prepare persistent range: {}",
									e
								))));
							}
						};
						let mut params: Vec<Box<dyn ToSql>> = Vec::new();
						if let Some((hi, lo, r)) = bound_value(lower) {
							params.push(Box::new(hi));
							params.push(Box::new(lo));
							params.push(Box::new(r));
						}
						if let Some((hi, lo, r)) = bound_value(upper) {
							params.push(Box::new(hi));
							params.push(Box::new(lo));
							params.push(Box::new(r));
						}
						params.push(Box::new(version_bytes.clone()));
						let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();
						match stmt.query_map(params_from_iter(flat), |row| {
							let hi: i64 = row.get(0)?;
							let lo: i64 = row.get(1)?;
							let r: i64 = row.get(2)?;
							let version_blob: Vec<u8> = row.get(3)?;
							let value: Option<Vec<u8>> = row.get(4)?;
							Ok(RawEntry {
								key: partitioned_key_for(storage_id, hi, lo, r),
								version: version_from_bytes(&version_blob),
								value: value.map(CowVec::new),
							})
						}) {
							Ok(rows) => rows
								.collect::<Result<Vec<_>, SqliteError>>()
								.map_err(|e| {
									error!(internal(format!(
										"Failed to read persistent row: {}",
										e
									)))
								})?,
							Err(e) if e.to_string().contains("no such table") => {
								cursor.finish_with(RangeStop::AbsentTable);
								return Ok(RangeBatch::empty());
							}
							Err(e) => {
								return Err(error!(internal(format!(
									"Failed to scan persistent range: {}",
									e
								))));
							}
						}
					}
				}
			}
			SqliteSchema::Series | SqliteSchema::PartitionedSeries => {
				let storage_id = storage.expect("series schema entry kinds always carry a storage id");
				let widths = series_suffix_widths(table_sql.schema)
					.expect("only the series schemas reach a series range");
				let header = series_storage_header(table_sql.schema, storage_id)
					.expect("only the series schemas reach a series range");
				let bounds = series_range_bounds(header.as_slice(), widths, req.start, req.end)
					.ok_or_else(|| {
						error!(internal(
							"a range bound is not a key of the series table it was \
							 routed to"
								.to_string()
						))
					})?;
				let (lower, upper) = match bounds {
					SeriesRangeBounds::Empty => {
						cursor.finish_with(RangeStop::Scanned);
						return Ok(RangeBatch::empty());
					}
					SeriesRangeBounds::Range {
						lower,
						upper,
					} => (lower, upper),
				};
				let last_columns = cursor
					.last_key()
					.map(|k| {
						key_ints(table_sql.schema, k.as_slice()).ok_or_else(|| {
							error!(internal(
								"a range cursor does not decode as a key of its \
								 own series table"
									.to_string()
							))
						})
					})
					.transpose()?;
				let (lower, upper) = resume_bounds(lower, upper, last_columns, req.descending);
				let partitioned = table_sql.schema == SqliteSchema::PartitionedSeries;
				let sql = if partitioned {
					build_range_current_sql_partitioned_series(
						&table_sql.table_name,
						bound_shape_of(&lower),
						bound_shape_of(&upper),
						req.descending,
						limit_i64,
					)
				} else {
					build_range_current_sql_series(
						&table_sql.table_name,
						bound_shape_of(&lower),
						bound_shape_of(&upper),
						req.descending,
						limit_i64,
					)
				};
				let mut stmt = match conn.prepare_cached(&sql) {
					Ok(s) => s,
					Err(e) if e.to_string().contains("no such table") => {
						cursor.finish_with(RangeStop::AbsentTable);
						return Ok(RangeBatch::empty());
					}
					Err(e) => {
						return Err(error!(internal(format!(
							"Failed to prepare persistent range: {}",
							e
						))));
					}
				};
				let mut params: Vec<Box<dyn ToSql>> = Vec::new();
				for columns in [bound_value_ref(&lower), bound_value_ref(&upper)].into_iter().flatten()
				{
					for column in columns {
						params.push(Box::new(*column));
					}
				}
				params.push(Box::new(version_bytes.clone()));
				let key_columns = table_sql.schema.key_column_count();
				let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();
				match stmt.query_map(params_from_iter(flat), |row| {
					let mut columns = Vec::with_capacity(key_columns);
					for column in 0..key_columns {
						columns.push(row.get::<_, i64>(column)?);
					}
					let version_blob: Vec<u8> = row.get(key_columns)?;
					let value: Option<Vec<u8>> = row.get(key_columns + 1)?;
					let key = if partitioned {
						partitioned_series_key_for(
							storage_id, columns[0], columns[1], columns[2], columns[3],
							columns[4],
						)
					} else {
						series_key_for(storage_id, columns[0], columns[1], columns[2])
					};
					Ok(RawEntry {
						key,
						version: version_from_bytes(&version_blob),
						value: value.map(CowVec::new),
					})
				}) {
					Ok(rows) => rows.collect::<Result<Vec<_>, SqliteError>>().map_err(|e| {
						error!(internal(format!("Failed to read persistent row: {}", e)))
					})?,
					Err(e) if e.to_string().contains("no such table") => {
						cursor.finish_with(RangeStop::AbsentTable);
						return Ok(RangeBatch::empty());
					}
					Err(e) => {
						return Err(error!(internal(format!(
							"Failed to scan persistent range: {}",
							e
						))));
					}
				}
			}
		};
		let page_was_full = raw.len() >= req.batch_size;
		let last_scanned = raw.last().map(|e| e.key.clone());
		record_stored_rows_read(raw.len() as u64);
		record_dead_entries(raw.iter().filter(|e| e.value.is_none()).count() as u64);
		let entries: Vec<RawEntry> = raw.into_iter().filter(|e| req.scope.contains(e.version)).collect();

		if let Some(last) = last_scanned {
			cursor.advance(last);
		}
		if !page_was_full {
			cursor.finish_with(RangeStop::Scanned);
		}

		let has_more = !cursor.is_exhausted();
		Ok(RangeBatch {
			entries,
			has_more,
		})
	}
}

fn write_saved_through(tx: &Transaction<'_>, version: CommitVersion) -> Result<(), ValueError> {
	tx.execute_batch(r#"CREATE TABLE IF NOT EXISTS "multi_meta" (key TEXT PRIMARY KEY, value INTEGER NOT NULL)"#)
		.map_err(|e| error!(internal(format!("Failed to ensure multi_meta: {}", e))))?;
	let value = i64::try_from(version.0).expect("a saved-through version fits a sqlite integer");
	tx.prepare_cached(
		r#"INSERT INTO "multi_meta" (key, value) VALUES ('saved_through', ?1)
		   ON CONFLICT(key) DO UPDATE SET value = excluded.value WHERE excluded.value > value"#,
	)
	.map_err(|e| error!(internal(format!("Failed to prepare saved_through: {}", e))))?
	.execute([value])
	.map_err(|e| error!(internal(format!("Failed to write saved_through: {}", e))))?;
	Ok(())
}

fn any_current_row(conn: &Connection) -> bool {
	let mut stmt = conn
		.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
		.expect("persistent table listing could not be prepared");
	let names: Vec<String> = stmt
		.query_map([], |row| row.get::<_, String>(0))
		.expect("persistent table listing failed")
		.collect::<Result<Vec<String>, SqliteError>>()
		.expect("persistent table name could not be read");
	drop(stmt);

	for name in names {
		if current_table_name_to_entry(&name).is_none() {
			continue;
		}
		let exists: i64 = conn
			.query_row(&build_current_exists_sql(&name), [], |row| row.get(0))
			.expect("persistent existence probe failed");
		if exists != 0 {
			return true;
		}
	}
	false
}

fn highest_current_version(conn: &Connection) -> u64 {
	let mut stmt = conn
		.prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
		.expect("persistent table listing could not be prepared");
	let names: Vec<String> = stmt
		.query_map([], |row| row.get::<_, String>(0))
		.expect("persistent table listing failed")
		.collect::<Result<Vec<String>, SqliteError>>()
		.expect("persistent table name could not be read");
	drop(stmt);

	let mut highest = 0u64;
	for name in names {
		if current_table_name_to_entry(&name).is_none() {
			continue;
		}
		let blob: Option<Vec<u8>> = conn
			.query_row(&build_max_version_sql(&name), [], |row| row.get(0))
			.expect("persistent high water probe failed");
		if let Some(blob) = blob {
			highest = highest.max(version_from_bytes(&blob).0);
		}
	}
	highest
}

fn series_columns(schema: SqliteSchema) -> &'static [&'static str] {
	schema.series_key_columns().expect("only the series schemas reach a series query builder")
}

fn read_table_columns(conn: &Connection, table_name: &str) -> Result<Vec<(String, String)>, ValueError> {
	let mut stmt = conn
		.prepare(&format!("PRAGMA table_info(\"{}\")", table_name))
		.map_err(|e| error!(internal(format!("Failed to prepare a layout probe for {}: {}", table_name, e))))?;
	let rows = stmt
		.query_map([], |row| Ok((row.get::<_, String>(1)?, row.get::<_, String>(2)?)))
		.map_err(|e| error!(internal(format!("Failed to probe the layout of {}: {}", table_name, e))))?;
	rows.collect::<Result<Vec<_>, SqliteError>>()
		.map_err(|e| error!(internal(format!("Failed to read the layout of {}: {}", table_name, e))))
}

fn resolve_schema(conn: &Connection, table: EntryKind) -> Result<SqliteSchema, ValueError> {
	let Some(narrow) = narrow_series_schema(table) else {
		return Ok(sqlite_schema(table));
	};
	let table_name = current_table_name(table);
	let columns = read_table_columns(conn, &table_name)?;
	series_schema_from_columns(narrow, &columns).ok_or_else(|| {
		error!(internal(format!(
			"Persistent table {} carries neither the blob series layout nor the narrow one; \
			 refusing to read it under a guessed schema, which would return zero rows silently",
			table_name
		)))
	})
}

fn source_storage(table: EntryKind) -> Option<StorageId> {
	match table {
		EntryKind::Source(storage, _) | EntryKind::PartitionedSource(storage, _) => Some(storage),
		EntryKind::Multi => None,
	}
}

fn push_key_params(schema: SqliteSchema, key: &[u8], boxed: &mut Vec<Box<dyn ToSql>>) -> Result<(), ValueError> {
	match schema {
		SqliteSchema::Blob => {
			boxed.push(Box::new(key.to_vec()));
		}
		SqliteSchema::Row => {
			let ident = row_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a row-schema table received a key that does not decode as a RowKey"
						.to_string()
				))
			})?;
			boxed.push(Box::new(row_to_sql(ident.row().0)));
		}
		SqliteSchema::Partitioned => {
			let ident = partitioned_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a partitioned-schema table received a key that does not decode as a \
					 PartitionedRowKey"
						.to_string()
				))
			})?;
			boxed.push(Box::new(partition_half_to_sql(ident.partition_hi())));
			boxed.push(Box::new(partition_half_to_sql(ident.partition_lo())));
			boxed.push(Box::new(row_to_sql(ident.row().0)));
		}
		SqliteSchema::Series => {
			let ident = series_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a series-schema table received a key that does not decode as a \
					 SeriesRowKey"
						.to_string()
				))
			})?;
			let columns = ident.to_sql_columns();
			boxed.push(Box::new(columns.variant_tag));
			boxed.push(Box::new(columns.key));
			boxed.push(Box::new(columns.sequence));
		}
		SqliteSchema::PartitionedSeries => {
			let ident = partitioned_series_ident_of(key).ok_or_else(|| {
				error!(internal(
					"a partitioned-series-schema table received a key that does not decode \
					 as a PartitionedSeriesRowKey"
						.to_string()
				))
			})?;
			let columns = ident.to_sql_columns();
			boxed.push(Box::new(columns.partition_hi));
			boxed.push(Box::new(columns.partition_lo));
			boxed.push(Box::new(columns.variant_tag));
			boxed.push(Box::new(columns.key));
			boxed.push(Box::new(columns.sequence));
		}
	}
	Ok(())
}

enum ReturnedKey {
	Blob(Vec<u8>),
	Row(i64),
	Partitioned(i64, i64, i64),
	Series(i64, i64, i64),
	PartitionedSeries(i64, i64, i64, i64, i64),
}

impl ReturnedKey {
	fn into_encoded_key(self, storage: Option<StorageId>) -> EncodedKey {
		match self {
			ReturnedKey::Blob(bytes) => EncodedKey::new(bytes),
			ReturnedKey::Row(row) => row_key_for(
				storage.expect("a row-schema table's entry kind always carries a storage id"),
				row,
			),
			ReturnedKey::Partitioned(hi, lo, row) => partitioned_key_for(
				storage.expect("a partitioned-schema table's entry kind always carries a storage id"),
				hi,
				lo,
				row,
			),
			ReturnedKey::Series(variant_tag, key, sequence) => series_key_for(
				storage.expect("a series-schema table's entry kind always carries a storage id"),
				variant_tag,
				key,
				sequence,
			),
			ReturnedKey::PartitionedSeries(hi, lo, variant_tag, key, sequence) => {
				partitioned_series_key_for(
					storage.expect(
						"a partitioned-series-schema table's entry kind always carries a \
						 storage id",
					),
					hi,
					lo,
					variant_tag,
					key,
					sequence,
				)
			}
		}
	}
}

fn key_ints(schema: SqliteSchema, key: &[u8]) -> Option<Vec<i64>> {
	match schema {
		SqliteSchema::Blob => None,
		SqliteSchema::Row => row_ident_of(key).map(|ident| vec![row_to_sql(ident.row().0)]),
		SqliteSchema::Partitioned => partitioned_ident_of(key).map(|ident| {
			vec![
				partition_half_to_sql(ident.partition_hi()),
				partition_half_to_sql(ident.partition_lo()),
				row_to_sql(ident.row().0),
			]
		}),
		SqliteSchema::Series => series_ident_of(key).map(|ident| {
			let columns = ident.to_sql_columns();
			vec![columns.variant_tag, columns.key, columns.sequence]
		}),
		SqliteSchema::PartitionedSeries => partitioned_series_ident_of(key).map(|ident| {
			let columns = ident.to_sql_columns();
			vec![
				columns.partition_hi,
				columns.partition_lo,
				columns.variant_tag,
				columns.key,
				columns.sequence,
			]
		}),
	}
}

fn read_returned_key(schema: SqliteSchema, row: &Row) -> Result<ReturnedKey, SqliteError> {
	match schema {
		SqliteSchema::Blob => Ok(ReturnedKey::Blob(row.get::<_, Vec<u8>>(0)?)),
		SqliteSchema::Row => Ok(ReturnedKey::Row(row.get::<_, i64>(0)?)),
		SqliteSchema::Partitioned => Ok(ReturnedKey::Partitioned(row.get(0)?, row.get(1)?, row.get(2)?)),
		SqliteSchema::Series => Ok(ReturnedKey::Series(row.get(0)?, row.get(1)?, row.get(2)?)),
		SqliteSchema::PartitionedSeries => Ok(ReturnedKey::PartitionedSeries(
			row.get(0)?,
			row.get(1)?,
			row.get(2)?,
			row.get(3)?,
			row.get(4)?,
		)),
	}
}

fn expiry_stamp(table: EntryKind, value: Option<&CowVec<u8>>) -> Option<DateTime> {
	match (table, value) {
		(EntryKind::Source(_, _) | EntryKind::PartitionedSource(_, _), Some(row))
			if row.len() >= SHAPE_HEADER_SIZE =>
		{
			Some(read_updated_at(row))
		}
		_ => None,
	}
}

fn resume_bounds<T: Ord>(lower: Bound<T>, upper: Bound<T>, last: Option<T>, descending: bool) -> (Bound<T>, Bound<T>) {
	let Some(last) = last else {
		return (lower, upper);
	};
	if descending {
		let tighter = match &upper {
			Bound::Included(end) | Bound::Excluded(end) => last <= *end,
			Bound::Unbounded => true,
		};
		(
			lower,
			if tighter {
				Bound::Excluded(last)
			} else {
				upper
			},
		)
	} else {
		let tighter = match &lower {
			Bound::Included(start) | Bound::Excluded(start) => last >= *start,
			Bound::Unbounded => true,
		};
		(
			if tighter {
				Bound::Excluded(last)
			} else {
				lower
			},
			upper,
		)
	}
}

fn bound_shape_of<T>(b: &Bound<T>) -> Bound<()> {
	match b {
		Bound::Included(_) => Bound::Included(()),
		Bound::Excluded(_) => Bound::Excluded(()),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn partitioned_triple(key: &StoragePartitionedRowKey) -> (i64, i64, i64) {
	(partition_half_to_sql(key.partition_hi()), partition_half_to_sql(key.partition_lo()), row_to_sql(key.row().0))
}

fn series_triple(key: &StorageSeriesKey) -> (i64, i64, i64) {
	let columns = key.to_sql_columns();
	(columns.variant_tag, columns.key, columns.sequence)
}

fn partitioned_series_columns(key: &StoragePartitionedSeriesKey) -> (i64, i64, i64, i64, i64) {
	let columns = key.to_sql_columns();
	(columns.partition_hi, columns.partition_lo, columns.variant_tag, columns.key, columns.sequence)
}

fn bound_value_ref<T>(b: &Bound<T>) -> Option<&T> {
	match b {
		Bound::Included(v) | Bound::Excluded(v) => Some(v),
		Bound::Unbounded => None,
	}
}

fn bound_value<T: Copy>(b: Bound<T>) -> Option<T> {
	match b {
		Bound::Included(v) | Bound::Excluded(v) => Some(v),
		Bound::Unbounded => None,
	}
}

struct RangeChunkRequest<'a> {
	table: EntryKind,
	start: Bound<&'a [u8]>,
	end: Bound<&'a [u8]>,
	scope: MultiVersionScope,
	batch_size: usize,
	descending: bool,
}

impl SqlitePersistentStorage {
	#[instrument(name = "store::multi::persistent::sqlite::get::source", level = "trace", skip(self, keys), fields(key_count = keys.len(), version = version.0))]
	fn get_source(
		&self,
		table: EntryKind,
		keys: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		self.get_impl(table, keys, version)
	}

	#[instrument(name = "store::multi::persistent::sqlite::get::multi", level = "trace", skip(self, keys), fields(key_count = keys.len(), version = version.0))]
	fn get_multi(
		&self,
		table: EntryKind,
		keys: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		self.get_impl(table, keys, version)
	}

	fn get_impl(
		&self,
		table: EntryKind,
		keys: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		let mut out = vec![VersionedGetResult::NotFound; keys.len()];
		if keys.is_empty() {
			return Ok(out);
		}

		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Ok(out);
		};
		let table_sql = self.table_sql(conn, table)?;
		if table_sql.schema == SqliteSchema::Blob {
			drop(guard);
			return self.get_blob(&table_sql, keys, version, &mut out).map(|()| out);
		}

		let key_columns = table_sql.schema.key_column_count();
		let mut index: HashMap<Vec<i64>, usize> = HashMap::with_capacity(keys.len());
		let mut per_key_params: Vec<Vec<i64>> = Vec::with_capacity(keys.len());
		for (i, &k) in keys.iter().enumerate() {
			let params = key_ints(table_sql.schema, k).ok_or_else(|| {
				error!(internal(
					"a get key does not decode under its own table's narrow schema".to_string()
				))
			})?;
			debug_assert_eq!(params.len(), key_columns);
			index.insert(params.clone(), i);
			per_key_params.push(params);
		}

		for chunk in per_key_params.chunks(GET_CHUNK) {
			let bucket = bucket_key_count(chunk.len());
			let sql = match table_sql.schema {
				SqliteSchema::Row => build_get_current_sql_row(&table_sql.table_name, bucket),
				SqliteSchema::Partitioned => {
					build_get_current_sql_partitioned(&table_sql.table_name, bucket)
				}
				SqliteSchema::Series | SqliteSchema::PartitionedSeries => build_get_current_sql_keyed(
					&table_sql.table_name,
					series_columns(table_sql.schema),
					bucket,
				),
				SqliteSchema::Blob => unreachable!("blob schema handled by get_blob"),
			};
			let mut stmt = match conn.prepare_cached(&sql) {
				Ok(stmt) => stmt,
				Err(e) if e.to_string().contains("no such table") => return Ok(out),
				Err(e) => {
					return Err(error!(internal(format!(
						"Failed to prepare persistent get: {}",
						e
					))));
				}
			};

			let pad = chunk[0].clone();
			let mut padded: Vec<i64> = Vec::with_capacity(bucket * key_columns);
			for p in chunk {
				padded.extend_from_slice(p);
			}
			for _ in chunk.len()..bucket {
				padded.extend_from_slice(&pad);
			}
			let mut rows = stmt
				.query(params_from_iter(padded))
				.map_err(|e| error!(internal(format!("Failed to query persistent get: {}", e))))?;

			while let Some(row) = rows
				.next()
				.map_err(|e| error!(internal(format!("Failed to read persistent get row: {}", e))))?
			{
				let key_params: Vec<i64> = (0..key_columns)
					.map(|c| {
						row.get::<_, i64>(c).map_err(|e| {
							error!(internal(format!(
								"Failed to read persistent get key: {}",
								e
							)))
						})
					})
					.collect::<Result<Vec<_>, ValueError>>()?;
				let Some(&i) = index.get(&key_params) else {
					continue;
				};
				let version_bytes: Vec<u8> = row.get(key_columns).map_err(|e| {
					error!(internal(format!("Failed to read persistent get version: {}", e)))
				})?;
				let stored_version = version_from_bytes(&version_bytes);
				if stored_version > version {
					continue;
				}
				let value: Option<Vec<u8>> = row.get(key_columns + 1).map_err(|e| {
					error!(internal(format!("Failed to read persistent get value: {}", e)))
				})?;
				out[i] = match value {
					Some(v) => VersionedGetResult::Value {
						value: CowVec::new(v),
						version: stored_version,
					},
					None => VersionedGetResult::Tombstone,
				};
			}
		}

		Ok(out)
	}

	fn get_blob(
		&self,
		table_sql: &TableSql,
		keys: &[&[u8]],
		version: CommitVersion,
		out: &mut [VersionedGetResult],
	) -> Result<(), ValueError> {
		let index: HashMap<&[u8], usize> = keys.iter().enumerate().map(|(i, &k)| (k, i)).collect();
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Ok(());
		};

		for chunk in keys.chunks(GET_CHUNK) {
			let bucket = bucket_key_count(chunk.len());
			let sql = build_get_current_sql(&table_sql.table_name, bucket);
			let mut stmt = match conn.prepare_cached(&sql) {
				Ok(stmt) => stmt,
				Err(e) if e.to_string().contains("no such table") => return Ok(()),
				Err(e) => {
					return Err(error!(internal(format!(
						"Failed to prepare persistent get: {}",
						e
					))));
				}
			};

			let pad_key = chunk[0];
			let padded = chunk.iter().copied().chain(repeat_n(pad_key, bucket - chunk.len()));
			let mut rows = stmt
				.query(params_from_iter(padded))
				.map_err(|e| error!(internal(format!("Failed to query persistent get: {}", e))))?;

			while let Some(row) = rows
				.next()
				.map_err(|e| error!(internal(format!("Failed to read persistent get row: {}", e))))?
			{
				let key_ref = row.get_ref(0).map_err(|e| {
					error!(internal(format!("Failed to read persistent get key: {}", e)))
				})?;
				let key = key_ref.as_blob().map_err(|e| {
					error!(internal(format!("Failed to decode persistent get key: {}", e)))
				})?;
				let Some(&i) = index.get(key) else {
					continue;
				};
				let version_ref = row.get_ref(1).map_err(|e| {
					error!(internal(format!("Failed to read persistent get version: {}", e)))
				})?;
				let version_bytes = version_ref.as_blob().map_err(|e| {
					error!(internal(format!("Failed to decode persistent get version: {}", e)))
				})?;
				let stored_version = version_from_bytes(version_bytes);
				if stored_version > version {
					continue;
				}
				let value: Option<Vec<u8>> = row.get(2).map_err(|e| {
					error!(internal(format!("Failed to read persistent get value: {}", e)))
				})?;
				out[i] = match value {
					Some(v) => VersionedGetResult::Value {
						value: CowVec::new(v),
						version: stored_version,
					},
					None => VersionedGetResult::Tombstone,
				};
			}
		}

		Ok(())
	}
}

impl TierStorage for SqlitePersistentStorage {
	fn get(
		&self,
		_ctx: &TransactionContext,
		table: EntryKind,
		keys: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		match table {
			EntryKind::Source(_, _) => self.get_source(table, keys, version),
			_ => self.get_multi(table, keys, version),
		}
	}

	fn set(&self, version: CommitVersion, batches: TierBatch) -> Result<(), ValueError> {
		self.set_collecting_accepted(version, batches)?;
		Ok(())
	}

	#[instrument(name = "store::multi::persistent::sqlite::range", level = "trace", skip(self, _ctx, cursor, start, end), fields(table = ?table, batch_size = batch_size))]
	fn range_next(
		&self,
		_ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		self.range_chunk(
			cursor,
			RangeChunkRequest {
				table,
				start,
				end,
				scope,
				batch_size,
				descending: false,
			},
		)
	}

	#[instrument(name = "store::multi::persistent::sqlite::range_rev", level = "trace", skip(self, _ctx, cursor, start, end), fields(table = ?table, batch_size = batch_size))]
	fn range_rev_next(
		&self,
		_ctx: &TransactionContext,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError> {
		self.range_chunk(
			cursor,
			RangeChunkRequest {
				table,
				start,
				end,
				scope,
				batch_size,
				descending: true,
			},
		)
	}

	fn ensure_table(&self, table: EntryKind) -> Result<(), ValueError> {
		let guard = self.inner.conn.lock();
		let Some(conn) = guard.as_ref() else {
			return Ok(());
		};
		let table_sql = self.table_sql(conn, table)?;
		Self::create_table_if_needed(conn, &table_sql.create_sql)
			.map_err(|e| error!(internal(format!("Failed to ensure persistent table: {}", e))))
	}
}

impl Shutdown for SqlitePersistentStorage {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("multi store");
		if let Some(conn) = self.inner.conn.lock().take() {
			if let Err(e) = pragma::shutdown(&conn) {
				errors.fail("sqlite close", e);
			}
			drop(conn);
		}
		self.inner.readers.shutdown();
		errors.finish()
	}
}

#[cfg(test)]
mod tests;
