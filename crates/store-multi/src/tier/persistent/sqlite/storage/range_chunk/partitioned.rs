// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{error::diagnostic::internal::internal, interface::catalog::storage::StorageId};
use reifydb_store_commit::{RangeCursor, RangeStop, RawEntry};
use reifydb_value::{error, error::ValueError, util::cowvec::CowVec};
use rusqlite::{Connection, Error as SqliteError, ToSql, params_from_iter};

use crate::tier::persistent::sqlite::{
	query::{
		range::{build_range_current_sql_partitioned, build_range_current_sql_partitioned_exact},
		version_from_bytes,
	},
	schema::{
		PartitionedRangeBounds, partitioned_ident_of, partitioned_key_for, partitioned_range_bounds,
		partitioned_row_header, row_to_sql,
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
	let storage_id = storage.expect("partitioned schema entry kinds always carry a storage id");
	let header = partitioned_row_header(storage_id);
	let bounds = partitioned_range_bounds(header.as_slice(), req.start, req.end).ok_or_else(|| {
		error!(internal("a range bound is not a key of the partitioned table it was routed to".to_string()))
	})?;
	let last = cursor
		.last_key()
		.map(|k| {
			partitioned_ident_of(k.as_slice())
				.map(|ident| (ident.partition.0.as_bytes().to_vec(), row_to_sql(ident.row().0)))
				.ok_or_else(|| {
					error!(internal(
						"a range cursor does not decode as a PartitionedRowKey".to_string()
					))
				})
		})
		.transpose()?;
	let (sql, mut params): (String, Vec<Box<dyn ToSql>>) = match bounds {
		PartitionedRangeBounds::Empty => {
			cursor.finish_with(RangeStop::Scanned);
			return Ok(None);
		}
		PartitionedRangeBounds::ExactPartition {
			partition,
			lower_row,
			upper_row,
		} => {
			let (lower_row, upper_row) =
				resume_bounds(lower_row, upper_row, last.map(|(_, row)| row), req.descending);
			let sql = build_range_current_sql_partitioned_exact(
				&table_sql.table_name,
				bound_shape_of(&lower_row),
				bound_shape_of(&upper_row),
				req.descending,
				limit_i64,
			);
			let mut params: Vec<Box<dyn ToSql>> = vec![Box::new(partition)];
			for row in [bound_value(lower_row), bound_value(upper_row)].into_iter().flatten() {
				params.push(Box::new(row));
			}
			(sql, params)
		}
		PartitionedRangeBounds::Open {
			lower,
			upper,
		} => {
			let (lower, upper) = resume_bounds(lower, upper, last, req.descending);
			let sql = build_range_current_sql_partitioned(
				&table_sql.table_name,
				bound_shape_of(&lower),
				bound_shape_of(&upper),
				req.descending,
				limit_i64,
			);
			let mut params: Vec<Box<dyn ToSql>> = Vec::new();
			for (partition, row) in [bound_value(lower), bound_value(upper)].into_iter().flatten() {
				params.push(Box::new(partition));
				params.push(Box::new(row));
			}
			(sql, params)
		}
	};
	params.push(Box::new(version_bytes.to_vec()));
	let mut stmt = match conn.prepare_cached(&sql) {
		Ok(s) => s,
		Err(e) if e.to_string().contains("no such table") => {
			cursor.finish_with(RangeStop::AbsentTable);
			return Ok(None);
		}
		Err(e) => {
			return Err(error!(internal(format!("Failed to prepare persistent range: {}", e))));
		}
	};
	let flat: Vec<&dyn ToSql> = params.iter().map(|p| p.as_ref()).collect();
	let raw = match stmt.query_map(params_from_iter(flat), |row| {
		let partition: Vec<u8> = row.get(0)?;
		let r: i64 = row.get(1)?;
		let version_blob: Vec<u8> = row.get(2)?;
		let value: Option<Vec<u8>> = row.get(3)?;
		Ok(RawEntry {
			key: partitioned_key_for(storage_id, &partition, r),
			version: version_from_bytes(&version_blob),
			value: value.map(CowVec::new),
		})
	}) {
		Ok(rows) => rows
			.collect::<Result<Vec<_>, SqliteError>>()
			.map_err(|e| error!(internal(format!("Failed to read persistent row: {}", e))))?,
		Err(e) if e.to_string().contains("no such table") => {
			cursor.finish_with(RangeStop::AbsentTable);
			return Ok(None);
		}
		Err(e) => {
			return Err(error!(internal(format!("Failed to scan persistent range: {}", e))));
		}
	};
	Ok(Some(raw))
}
