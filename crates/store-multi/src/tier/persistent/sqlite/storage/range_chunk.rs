// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	error::diagnostic::internal::internal,
	metrics::scan::{record_dead_entries, record_stored_rows_read},
};
use reifydb_store_commit::{RangeBatch, RangeCursor, RangeStop, RawEntry};
use reifydb_value::{error, error::ValueError, util::cowvec::CowVec};
use rusqlite::{Error as SqliteError, ToSql, params_from_iter};

use crate::tier::persistent::sqlite::{
	entry::SqliteSchema,
	query::{
		range::{
			build_range_current_sql, build_range_current_sql_partitioned,
			build_range_current_sql_partitioned_exact, build_range_current_sql_partitioned_series,
			build_range_current_sql_row, build_range_current_sql_series,
		},
		version_from_bytes, version_to_bytes,
	},
	schema::{
		PartitionedRangeBounds, SeriesRangeBounds, partition_half_to_sql, partitioned_ident_of,
		partitioned_key_for, partitioned_range_bounds, partitioned_series_key_for, row_ident_of, row_key_for,
		row_range_bounds, row_to_sql, series_key_for, series_range_bounds, series_storage_header,
		series_suffix_widths,
	},
	storage::{
		SqlitePersistentStorage,
		bounds::{bound_shape_of, bound_value, bound_value_ref, resume_bounds},
		key_params::key_ints,
		range_row::RangeChunkRequest,
		source_storage,
	},
};

impl SqlitePersistentStorage {
	pub(crate) fn range_chunk(
		&self,
		cursor: &mut RangeCursor,
		req: RangeChunkRequest<'_>,
	) -> Result<RangeBatch, ValueError> {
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
