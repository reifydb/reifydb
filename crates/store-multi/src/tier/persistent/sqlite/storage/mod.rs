// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod bounds;
mod key_params;
mod range_chunk;
mod range_row;
mod range_series;
mod remove;
mod sample;
mod scan;
mod tier;
mod write;

use std::sync::{
	Arc, OnceLock,
	atomic::{AtomicBool, AtomicU64, Ordering},
};

use reifydb_core::interface::store::EntryKind;
use reifydb_model::{
	common::CommitVersion, default::store::multi_filter_keys_min, error::diagnostic::internal::internal,
	interface::catalog::storage::StorageId, metrics::page_cache::PageCacheMetrics,
};
use reifydb_runtime::sync::{
	map::Map,
	mutex::{Mutex, MutexGuard},
};
use reifydb_sqlite::{
	SqliteConfig, SqliteTempPathGuard,
	memory::page_cache_metrics,
	pool::{OpenMessages, ReadPool, open},
};
use reifydb_value::{error, error::ValueError};
use rusqlite::{Connection, Error as SqliteError, Error, Transaction};
use tracing::{instrument, warn};

use crate::{
	filter::{MultiKeys, key::KeyFilter},
	tier::persistent::{
		EstimatedTableSize,
		sqlite::{
			entry::{
				SqliteSchema, current_table_name, current_table_name_to_entry, narrow_series_schema,
				series_schema_from_columns, sqlite_schema,
			},
			query::{
				build_chunked_upsert_sql, build_chunked_upsert_sql_partitioned,
				build_chunked_upsert_sql_row, build_create_current_sql,
				build_create_current_sql_partitioned, build_create_current_sql_partitioned_series,
				build_create_current_sql_row, build_create_current_sql_series,
				build_current_exists_sql, build_delete_current_sql,
				build_delete_current_sql_partitioned, build_delete_current_sql_row,
				build_max_version_sql, build_upsert_current_sql, build_upsert_current_sql_partitioned,
				build_upsert_current_sql_row,
				keyed::{
					build_chunked_upsert_sql_keyed, build_delete_current_sql_keyed,
					build_upsert_current_sql_keyed,
				},
				version_from_bytes,
			},
			sample::Samples,
			storage::sample::MultiSample,
		},
	},
};

const GET_CHUNK: usize = 900;

const UPSERT_CHUNK: usize = 100;

const GET_BUCKETS: [usize; 5] = [1, 8, 64, 512, GET_CHUNK];

const OPEN_MESSAGES: OpenMessages = OpenMessages {
	connect: "Failed to connect to persistent database",
	pragmas: "Failed to configure persistent SQLite pragmas",
	busy_timeout: "Failed to set persistent busy timeout",
	read_connect: "Failed to open persistent read connection",
	read_pragmas: "Failed to configure persistent read connection",
	read_busy_timeout: "Failed to set persistent read busy timeout",
};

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
	samples: Mutex<Samples<MultiSample>>,

	written_high_water: AtomicU64,
	opened_high_water: OnceLock<u64>,
	table_seen: AtomicBool,
}

pub(crate) struct TableSql {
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
			KeyFilter::<MultiKeys>::armed(multi_filter_keys_min())
		};

		let samples = Samples::load(&conn);

		Self {
			inner: Arc::new(SqlitePersistentStorageInner {
				conn: Mutex::new(Some(conn)),
				readers,
				table_sql: Map::new(),
				cache_hits: AtomicU64::new(0),
				cache_misses: AtomicU64::new(0),
				filter,
				samples: Mutex::new(samples),
				written_high_water: AtomicU64::new(0),
				opened_high_water: OnceLock::new(),
				table_seen: AtomicBool::new(false),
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
			Err(Error::QueryReturnedNoRows) => Ok(CommitVersion(0)),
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

	pub fn estimated_table_sizes(&self) -> Vec<EstimatedTableSize> {
		self.inner
			.samples
			.lock()
			.estimates()
			.map(|(table, rows, bytes)| EstimatedTableSize {
				table: *table,
				rows,
				bytes,
			})
			.collect()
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

	fn has_no_tables(&self, conn: &Connection) -> Result<bool, ValueError> {
		if self.inner.table_seen.load(Ordering::Relaxed) {
			return Ok(false);
		}
		let mut probe = conn
			.prepare_cached("SELECT EXISTS (SELECT 1 FROM sqlite_master)")
			.map_err(|e| error!(internal(format!("Failed to prepare a table probe: {}", e))))?;
		let seen: bool = probe
			.query_row([], |row| row.get(0))
			.map_err(|e| error!(internal(format!("Failed to probe for tables: {}", e))))?;
		if seen {
			self.inner.table_seen.store(true, Ordering::Relaxed);
			probe.discard();
		}
		Ok(!seen)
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
		EntryKind::Source(storage, _)
		| EntryKind::PartitionedSource(storage, _)
		| EntryKind::VolatileState(storage) => Some(storage),
		EntryKind::Multi => None,
	}
}

#[cfg(test)]
mod tests;
