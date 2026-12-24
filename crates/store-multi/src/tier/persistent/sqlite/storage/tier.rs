// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, iter::repeat_n, ops::Bound};

use reifydb_core::interface::store::EntryKind;
use reifydb_model::{common::CommitVersion, error::diagnostic::internal::internal};
use reifydb_runtime::{
	context::transaction::TransactionContext,
	shutdown::{Shutdown, ShutdownErrors},
};
use reifydb_sqlite::pragma;
use reifydb_store_commit::{MultiVersionScope, RangeBatch, RangeCursor, TierBatch, VersionedGetResult};
use reifydb_value::{error, error::ValueError, util::cowvec::CowVec};
use rusqlite::params_from_iter;
use tracing::{instrument, warn};

use crate::tier::{
	TierStorage,
	persistent::sqlite::{
		entry::SqliteSchema,
		query::{
			build_get_current_sql, build_get_current_sql_partitioned, build_get_current_sql_row,
			keyed::build_get_current_sql_keyed, version_from_bytes,
		},
		schema::KeyColumn,
		storage::{
			GET_CHUNK, SqlitePersistentStorage, TableSql, bucket_key_count, key_params::key_column_values,
			range_row::RangeChunkRequest, series_columns,
		},
	},
};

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
		let mut index: HashMap<Vec<KeyColumn>, usize> = HashMap::with_capacity(keys.len());
		let mut per_key_params: Vec<Vec<KeyColumn>> = Vec::with_capacity(keys.len());
		for (i, &k) in keys.iter().enumerate() {
			let params = key_column_values(table_sql.schema, k).ok_or_else(|| {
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
			let mut padded: Vec<KeyColumn> = Vec::with_capacity(bucket * key_columns);
			for p in chunk {
				padded.extend(p.iter().cloned());
			}
			for _ in chunk.len()..bucket {
				padded.extend(pad.iter().cloned());
			}
			let mut rows = stmt
				.query(params_from_iter(padded))
				.map_err(|e| error!(internal(format!("Failed to query persistent get: {}", e))))?;

			while let Some(row) = rows
				.next()
				.map_err(|e| error!(internal(format!("Failed to read persistent get row: {}", e))))?
			{
				let key_params: Vec<KeyColumn> = (0..key_columns)
					.map(|c| {
						row.get::<_, KeyColumn>(c).map_err(|e| {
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
