// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_core::{
	error::diagnostic::internal::internal,
	key::series::{StorageSeriesKey, partitioned::StoragePartitionedSeriesKey},
	metrics::scan::{record_dead_entries, record_stored_rows_read},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store::coverage::cursor::Cursor;
use reifydb_store_commit::{RangeBatch, RangeStop, RawEntry};
use reifydb_value::{error, error::ValueError, util::cowvec::CowVec};
use rusqlite::{Error as SqliteError, ToSql, params_from_iter};

use crate::tier::persistent::{
	NarrowRangeRequest,
	sqlite::{
		query::{
			range::{build_range_current_sql_partitioned_series, build_range_current_sql_series},
			version_from_bytes, version_to_bytes,
		},
		series_key::{PartitionedSeriesKeyColumns, SeriesKeyColumns, SqliteColumns},
		storage::{
			SqlitePersistentStorage,
			bounds::{
				bound_shape_of, bound_value, partitioned_series_columns, resume_bounds, series_triple,
			},
		},
	},
};

impl SqlitePersistentStorage {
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
}
