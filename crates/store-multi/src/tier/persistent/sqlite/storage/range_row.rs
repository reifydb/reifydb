// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_core::interface::store::EntryKind;
use reifydb_model::{
	error::diagnostic::internal::internal,
	interface::store::cursor::Cursor,
	key::row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	metrics::scan::{record_dead_entries, record_stored_rows_read},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::{MultiVersionScope, RangeBatch, RangeStop, RawEntry};
use reifydb_value::{
	error,
	error::ValueError,
	util::cowvec::CowVec,
	value::{partition::Partition, row_number::RowNumber},
};
use rusqlite::{Error as SqliteError, ToSql, params_from_iter};

use crate::tier::persistent::{
	NarrowRangeRequest,
	sqlite::{
		query::{
			range::{
				build_newest_current_sql_partitioned, build_range_current_sql_partitioned,
				build_range_current_sql_row,
			},
			version_from_bytes, version_to_bytes,
		},
		schema::{row_from_sql, row_to_sql},
		storage::{
			SqlitePersistentStorage,
			bounds::{bound_shape_of, bound_value, partitioned_pair, resume_bounds},
		},
	},
};

const PARTITIONS_PER_QUERY: usize = 64;

impl SqlitePersistentStorage {
	pub(crate) fn newest_partitioned_rows(
		&self,
		_ctx: &TransactionContext,
		table: EntryKind,
		partitions: &[Partition],
		scope: MultiVersionScope,
	) -> Result<Vec<Option<RawEntry<StoragePartitionedRowKey>>>, ValueError> {
		let guard = self.inner.readers.acquire();
		let Some(conn) = guard.as_ref() else {
			return Err(error!(internal(
				"Persistent storage is shut down; refusing to report partitions empty having read \
				 nothing"
				.to_string()
			)));
		};
		let table_sql = self.table_sql(conn, table)?;
		let version_bytes = version_to_bytes(scope.read()).to_vec();
		let mut newest: HashMap<Partition, RawEntry<StoragePartitionedRowKey>> =
			HashMap::with_capacity(partitions.len());
		for chunk in partitions.chunks(PARTITIONS_PER_QUERY) {
			let sql = build_newest_current_sql_partitioned(&table_sql.table_name, chunk.len());
			let mut stmt = match conn.prepare_cached(&sql) {
				Ok(s) => s,
				Err(e) if e.to_string().contains("no such table") => {
					return Ok(vec![None; partitions.len()]);
				}
				Err(e) => {
					return Err(error!(internal(format!(
						"Failed to prepare persistent newest rows: {}",
						e
					))));
				}
			};
			let params =
				chunk.iter().map(|partition| partition.as_bytes()).chain([version_bytes.as_slice()]);
			let raw = stmt
				.query_map(params_from_iter(params), |row| {
					let partition: Vec<u8> = row.get(0)?;
					let r: i64 = row.get(1)?;
					let version_blob: Vec<u8> = row.get(2)?;
					let value: Option<Vec<u8>> = row.get(3)?;
					Ok(RawEntry {
						key: StoragePartitionedRowKey::new(
							Partition::from_encoded(&partition),
							RowNumber(row_from_sql(r)),
						),
						version: version_from_bytes(&version_blob),
						value: value.map(CowVec::new),
					})
				})
				.and_then(|rows| rows.collect::<Result<Vec<_>, SqliteError>>())
				.map_err(|e| {
					error!(internal(format!("Failed to read persistent newest rows: {}", e)))
				})?;
			record_stored_rows_read(raw.len() as u64);
			newest.extend(raw.into_iter().map(|entry| (entry.key.partition(), entry)));
		}
		Ok(partitions.iter().map(|partition| newest.get(partition).cloned()).collect())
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
			Bound::Included(key) => Bound::Included(partitioned_pair(key)),
			Bound::Excluded(key) => Bound::Excluded(partitioned_pair(key)),
			Bound::Unbounded => Bound::Unbounded,
		};
		let lower = to_sql_bound(req.start);
		let upper = to_sql_bound(req.end);
		let (lower, upper) =
			resume_bounds(lower, upper, cursor.last_key().map(partitioned_pair), req.descending);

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
		for (partition, row) in [bound_value(lower), bound_value(upper)].into_iter().flatten() {
			params.push(Box::new(partition));
			params.push(Box::new(row));
		}
		params.push(Box::new(version_bytes));
		let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();

		let raw: Vec<RawEntry<StoragePartitionedRowKey>> = match stmt.query_map(params_from_iter(flat), |row| {
			let partition: Vec<u8> = row.get(0)?;
			let r: i64 = row.get(1)?;
			let version_blob: Vec<u8> = row.get(2)?;
			let value: Option<Vec<u8>> = row.get(3)?;
			Ok(RawEntry {
				key: StoragePartitionedRowKey::new(
					Partition::from_encoded(&partition),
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
			cursor.advance(last.key.clone());
		}
		if !has_more {
			cursor.finish_with(RangeStop::Scanned);
		}
		Ok(RangeBatch {
			entries: raw,
			has_more,
		})
	}
}
pub(crate) struct RangeChunkRequest<'a> {
	pub(crate) table: EntryKind,
	pub(crate) start: Bound<&'a [u8]>,
	pub(crate) end: Bound<&'a [u8]>,
	pub(crate) scope: MultiVersionScope,
	pub(crate) batch_size: usize,
	pub(crate) descending: bool,
}
