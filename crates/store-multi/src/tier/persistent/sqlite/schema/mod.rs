// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::storage::StorageId,
	key::{
		partition::{PartitionEdge, partition_edge},
		row::{
			RowKey, StorageRowKey,
			partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
		},
		series::{
			SeriesRowKey, StorageSeriesKey,
			partitioned::{PartitionedSeriesRowKey, StoragePartitionedSeriesKey},
		},
	},
};
use reifydb_value::value::{partition::Partition, row_number::RowNumber};
use rusqlite::{
	Result as SqliteResult, ToSql,
	types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, ValueRef},
};

use crate::tier::{
	persistent::sqlite::{
		entry::SqliteSchema,
		series_key::{PartitionedSeriesKeyColumns, SeriesKeyColumns, SqliteColumns},
	},
	range::NarrowLayout,
};

const ROW_SUFFIX_WIDTHS: [usize; 1] = [8];
const SERIES_SUFFIX_WIDTHS: [usize; 3] = [2, 8, 8];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum KeyColumn {
	Int(i64),
	Bytes(Vec<u8>),
}

impl ToSql for KeyColumn {
	fn to_sql(&self) -> SqliteResult<ToSqlOutput<'_>> {
		match self {
			KeyColumn::Int(value) => value.to_sql(),
			KeyColumn::Bytes(bytes) => bytes.to_sql(),
		}
	}
}

impl FromSql for KeyColumn {
	fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
		match value {
			ValueRef::Integer(value) => Ok(KeyColumn::Int(value)),
			ValueRef::Blob(bytes) => Ok(KeyColumn::Bytes(bytes.to_vec())),
			_ => Err(FromSqlError::InvalidType),
		}
	}
}

pub(crate) fn row_ident_of(key: &[u8]) -> Option<StorageRowKey> {
	RowKey::decode(&EncodedKey::new(key)).map(StorageRowKey::from)
}

pub(crate) fn row_key_for(storage: StorageId, row: i64) -> EncodedKey {
	RowKey::encoded(storage, RowNumber(row_from_sql(row)))
}

pub(crate) fn partitioned_ident_of(key: &[u8]) -> Option<StoragePartitionedRowKey> {
	PartitionedRowKey::decode(&EncodedKey::new(key)).map(StoragePartitionedRowKey::from)
}

pub(crate) fn partitioned_key_for(storage: StorageId, partition: &[u8], row: i64) -> EncodedKey {
	PartitionedRowKey::encoded(storage, Partition::from_encoded(partition), RowNumber(row_from_sql(row)))
}

pub(crate) fn row_to_sql(row: u64) -> i64 {
	((!row) ^ (1u64 << 63)) as i64
}

pub(crate) fn row_from_sql(value: i64) -> u64 {
	!((value as u64) ^ (1u64 << 63))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowBoundary {
	Row(i64),
	Unbounded,
}

fn row_boundary(key: &[u8]) -> RowBoundary {
	match row_ident_of(key) {
		Some(ident) => RowBoundary::Row(row_to_sql(ident.row().0)),
		None => RowBoundary::Unbounded,
	}
}

pub(crate) struct RowRangeBounds {
	pub lower: Bound<i64>,
	pub upper: Bound<i64>,
}

fn row_bound(bound: Bound<&[u8]>) -> Bound<i64> {
	match bound {
		Bound::Included(k) => match row_boundary(k) {
			RowBoundary::Row(r) => Bound::Included(r),
			RowBoundary::Unbounded => Bound::Unbounded,
		},
		Bound::Excluded(k) => match row_boundary(k) {
			RowBoundary::Row(r) => Bound::Excluded(r),
			RowBoundary::Unbounded => Bound::Unbounded,
		},
		Bound::Unbounded => Bound::Unbounded,
	}
}

pub(crate) fn row_range_bounds(start: Bound<&[u8]>, end: Bound<&[u8]>) -> RowRangeBounds {
	RowRangeBounds {
		lower: row_bound(start),
		upper: row_bound(end),
	}
}

pub(crate) enum PartitionedRangeBounds {
	Empty,
	ExactPartition {
		partition: Vec<u8>,
		lower_row: Bound<i64>,
		upper_row: Bound<i64>,
	},
	Open {
		lower: Bound<(Vec<u8>, i64)>,
		upper: Bound<(Vec<u8>, i64)>,
	},
}

fn partition_and_row(columns: Vec<KeyColumn>) -> (Vec<u8>, i64) {
	let mut columns = columns.into_iter();
	match (columns.next(), columns.next()) {
		(Some(KeyColumn::Bytes(partition)), Some(KeyColumn::Int(row))) => (partition, row),
		other => panic!("a partitioned row edge must be a partition and a row, got {other:?}"),
	}
}

fn bound_map<T, U>(bound: Bound<T>, map: impl FnOnce(T) -> U) -> Bound<U> {
	match bound {
		Bound::Included(value) => Bound::Included(map(value)),
		Bound::Excluded(value) => Bound::Excluded(map(value)),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn ends_right_after(partition: &[u8], upper: &Bound<(Vec<u8>, i64)>) -> bool {
	match upper {
		Bound::Excluded((next, row)) => {
			*row == i64::MIN
				&& next.len() == partition.len() + 1
				&& next.starts_with(partition)
				&& next.ends_with(&[0x00])
		}
		_ => false,
	}
}

pub(crate) fn partitioned_range_bounds(
	header: &[u8],
	start: Bound<&[u8]>,
	end: Bound<&[u8]>,
) -> Option<PartitionedRangeBounds> {
	let (lower, upper) = match series_range_bounds(header, &ROW_SUFFIX_WIDTHS, true, start, end)? {
		SeriesRangeBounds::Empty => return Some(PartitionedRangeBounds::Empty),
		SeriesRangeBounds::Range {
			lower,
			upper,
		} => (bound_map(lower, partition_and_row), bound_map(upper, partition_and_row)),
	};
	let exact =
		match (&lower, &upper) {
			(Bound::Included((partition, _)) | Bound::Excluded((partition, _)), upper)
				if ends_right_after(partition, upper) =>
			{
				Some(Bound::Unbounded)
			}
			(
				Bound::Included((partition, _)) | Bound::Excluded((partition, _)),
				Bound::Included((end, row)),
			) if partition == end => Some(Bound::Included(*row)),
			(
				Bound::Included((partition, _)) | Bound::Excluded((partition, _)),
				Bound::Excluded((end, row)),
			) if partition == end => Some(Bound::Excluded(*row)),
			_ => None,
		};
	Some(match exact {
		Some(upper_row) => {
			let (partition, lower_row) = match lower {
				Bound::Included((partition, row)) => (partition, Bound::Included(row)),
				Bound::Excluded((partition, row)) => (partition, Bound::Excluded(row)),
				Bound::Unbounded => unreachable!("an exact partition range has a lower bound"),
			};
			PartitionedRangeBounds::ExactPartition {
				partition,
				lower_row,
				upper_row,
			}
		}
		None => PartitionedRangeBounds::Open {
			lower,
			upper,
		},
	})
}

pub(crate) fn partitioned_row_header(storage: StorageId) -> EncodedKey {
	<StoragePartitionedRowKey as NarrowLayout>::storage_start(storage)
}

pub(crate) fn series_ident_of(key: &[u8]) -> Option<StorageSeriesKey> {
	SeriesRowKey::decode(&EncodedKey::new(key)).map(StorageSeriesKey::from)
}

pub(crate) fn partitioned_series_ident_of(key: &[u8]) -> Option<StoragePartitionedSeriesKey> {
	PartitionedSeriesRowKey::decode(&EncodedKey::new(key)).map(StoragePartitionedSeriesKey::from)
}

pub(crate) fn series_key_for(storage: StorageId, variant_tag: i64, key: i64, sequence: i64) -> EncodedKey {
	StorageSeriesKey::from_sql_columns(SeriesKeyColumns {
		variant_tag,
		key,
		sequence,
	})
	.with_storage(storage)
	.encode()
}

pub(crate) fn partitioned_series_key_for(
	storage: StorageId,
	partition: Vec<u8>,
	variant_tag: i64,
	key: i64,
	sequence: i64,
) -> EncodedKey {
	StoragePartitionedSeriesKey::from_sql_columns(PartitionedSeriesKeyColumns {
		partition,
		variant_tag,
		key,
		sequence,
	})
	.with_storage(storage)
	.encode()
}

pub(crate) fn series_suffix_widths(schema: SqliteSchema) -> Option<&'static [usize]> {
	match schema {
		SqliteSchema::Series => Some(&SERIES_SUFFIX_WIDTHS),
		SqliteSchema::PartitionedSeries => Some(&SERIES_SUFFIX_WIDTHS),
		SqliteSchema::Blob | SqliteSchema::Row | SqliteSchema::Partitioned => None,
	}
}

pub(crate) fn series_storage_header(schema: SqliteSchema, storage: StorageId) -> Option<EncodedKey> {
	match schema {
		SqliteSchema::Series => Some(<StorageSeriesKey as NarrowLayout>::storage_start(storage)),
		SqliteSchema::PartitionedSeries => {
			Some(<StoragePartitionedSeriesKey as NarrowLayout>::storage_start(storage))
		}
		SqliteSchema::Blob | SqliteSchema::Row | SqliteSchema::Partitioned => None,
	}
}

fn series_column(field: &[u8]) -> i64 {
	match field.len() {
		2 => u16::from_be_bytes([field[0], field[1]]) as i64,
		_ => {
			let mut buf = [0u8; 8];
			buf.copy_from_slice(field);
			(u64::from_be_bytes(buf) ^ (1u64 << 63)) as i64
		}
	}
}

fn series_columns_of(suffix: &[u8], widths: &[usize]) -> Vec<KeyColumn> {
	let mut out = Vec::with_capacity(widths.len() + 1);
	let mut at = 0usize;
	for width in widths {
		out.push(KeyColumn::Int(series_column(&suffix[at..at + width])));
		at += width;
	}
	out
}

enum SeriesEdge {
	Below,
	Above,
	Columns(Vec<KeyColumn>, bool),
	Malformed,
}

fn padded_columns(partition: Option<Vec<u8>>, suffix: &[u8], widths: &[usize]) -> SeriesEdge {
	let suffix_len: usize = widths.iter().sum();
	if suffix.len() > suffix_len {
		return SeriesEdge::Malformed;
	}
	let mut padded = vec![0u8; suffix_len];
	padded[..suffix.len()].copy_from_slice(suffix);
	let mut columns: Vec<KeyColumn> = partition.map(KeyColumn::Bytes).into_iter().collect();
	columns.extend(series_columns_of(&padded, widths));
	SeriesEdge::Columns(columns, suffix.len() == suffix_len)
}

fn series_edge(header: &[u8], widths: &[usize], partitioned: bool, bytes: &[u8]) -> SeriesEdge {
	if !bytes.starts_with(header) {
		return if bytes < header {
			SeriesEdge::Below
		} else {
			SeriesEdge::Above
		};
	}
	let suffix = &bytes[header.len()..];
	if !partitioned {
		return padded_columns(None, suffix, widths);
	}
	match partition_edge(suffix) {
		PartitionEdge::Exact {
			partition,
			rest,
		} => padded_columns(Some(partition), rest, widths),
		PartitionEdge::StartOf(partition) => match padded_columns(Some(partition), &[], widths) {
			SeriesEdge::Columns(columns, _) => SeriesEdge::Columns(columns, false),
			edge => edge,
		},
	}
}

pub(crate) enum SeriesRangeBounds {
	Empty,
	Range {
		lower: Bound<Vec<KeyColumn>>,
		upper: Bound<Vec<KeyColumn>>,
	},
}

pub(crate) fn series_range_bounds(
	header: &[u8],
	widths: &[usize],
	partitioned: bool,
	start: Bound<&[u8]>,
	end: Bound<&[u8]>,
) -> Option<SeriesRangeBounds> {
	let lower = match start {
		Bound::Unbounded => Bound::Unbounded,
		Bound::Included(bytes) | Bound::Excluded(bytes) => {
			match series_edge(header, widths, partitioned, bytes) {
				SeriesEdge::Below => Bound::Unbounded,
				SeriesEdge::Above => return Some(SeriesRangeBounds::Empty),
				SeriesEdge::Malformed => return None,
				SeriesEdge::Columns(columns, exact) => {
					if exact && matches!(start, Bound::Excluded(_)) {
						Bound::Excluded(columns)
					} else {
						Bound::Included(columns)
					}
				}
			}
		}
	};

	let upper = match end {
		Bound::Unbounded => Bound::Unbounded,
		Bound::Included(bytes) | Bound::Excluded(bytes) => {
			match series_edge(header, widths, partitioned, bytes) {
				SeriesEdge::Above => Bound::Unbounded,
				SeriesEdge::Below => return Some(SeriesRangeBounds::Empty),
				SeriesEdge::Malformed => return None,
				SeriesEdge::Columns(columns, exact) => {
					if exact && matches!(end, Bound::Included(_)) {
						Bound::Included(columns)
					} else {
						Bound::Excluded(columns)
					}
				}
			}
		}
	};

	Some(SeriesRangeBounds::Range {
		lower,
		upper,
	})
}

#[cfg(test)]
mod tests;
