// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{error::diagnostic::internal::internal, interface::catalog::storage::StorageId};
use reifydb_store_commit::{RangeCursor, RangeStop, RawEntry};
use reifydb_value::{error, error::ValueError, util::cowvec::CowVec};
use rusqlite::{Connection, Error as SqliteError, ToSql, params_from_iter};

use crate::tier::persistent::sqlite::{
	query::{
		range::{build_range_current_sql_partitioned, build_range_current_sql_partitioned_exact},
		version_from_bytes,
	},
	schema::{
		PartitionedRangeBounds, partition_half_to_sql, partitioned_ident_of, partitioned_key_for,
		partitioned_range_bounds, row_to_sql,
	},
	storage::{
		TableSql,
		bounds::{bound_shape_of, bound_value, resume_bounds},
		range_row::RangeChunkRequest,
	},
};

pub(crate) fn range_partitioned(
	conn: &Connection,
	cursor: &mut RangeCursor,
	req: &RangeChunkRequest<'_>,
	table_sql: &TableSql,
	storage: Option<StorageId>,
	version_bytes: &[u8],
	limit_i64: i64,
) -> Result<Option<Vec<RawEntry>>, ValueError> {
	let bounds = partitioned_range_bounds(req.start, req.end);
	let storage_id = storage.expect("partitioned schema entry kinds always carry a storage id");
	let raw = match bounds {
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
			let (lower_row, upper_row) = resume_bounds(lower_row, upper_row, last_row, req.descending);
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
					return Ok(None);
				}
				Err(e) => {
					return Err(error!(internal(format!(
						"Failed to prepare persistent range: {}",
						e
					))));
				}
			};
			let mut params: Vec<Box<dyn ToSql>> = vec![Box::new(partition_hi), Box::new(partition_lo)];
			if let Some(v) = bound_value(lower_row) {
				params.push(Box::new(v));
			}
			if let Some(v) = bound_value(upper_row) {
				params.push(Box::new(v));
			}
			params.push(Box::new(version_bytes.to_vec()));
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
				Ok(rows) => rows.collect::<Result<Vec<_>, SqliteError>>().map_err(|e| {
					error!(internal(format!("Failed to read persistent row: {}", e)))
				})?,
				Err(e) if e.to_string().contains("no such table") => {
					cursor.finish_with(RangeStop::AbsentTable);
					return Ok(None);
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
			let last_triple = cursor
				.last_key()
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
			let (lower, upper) = resume_bounds(lower, upper, last_triple, req.descending);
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
					return Ok(None);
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
			params.push(Box::new(version_bytes.to_vec()));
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
				Ok(rows) => rows.collect::<Result<Vec<_>, SqliteError>>().map_err(|e| {
					error!(internal(format!("Failed to read persistent row: {}", e)))
				})?,
				Err(e) if e.to_string().contains("no such table") => {
					cursor.finish_with(RangeStop::AbsentTable);
					return Ok(None);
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
	Ok(Some(raw))
}
