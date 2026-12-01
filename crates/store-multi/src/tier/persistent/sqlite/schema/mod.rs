// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::{deserializer::KeyDeserializer, encoded::EncodedKey};
use reifydb_core::{
	interface::catalog::storage::StorageId,
	key::{
		catalog::KeyDeserializerCatalogExt,
		row::{
			RowKey, StorageRowKey,
			partitioned::{PartitionedRowKey, StoragePartitionedRowKey},
		},
		series::{
			SeriesRowKey, StorageSeriesKey,
			partitioned::{PartitionedSeriesRowKey, StoragePartitionedSeriesKey},
		},
		tag::KeyTag,
	},
};
use reifydb_value::value::{partition::Partition, row_number::RowNumber};

use crate::tier::{
	persistent::sqlite::{
		entry::SqliteSchema,
		series_key::{PartitionedSeriesKeyColumns, SeriesKeyColumns, SqliteColumns},
	},
	range::NarrowLayout,
};

const SERIES_SUFFIX_WIDTHS: [usize; 3] = [2, 8, 8];
const PARTITIONED_SERIES_SUFFIX_WIDTHS: [usize; 5] = [8, 8, 2, 8, 8];

pub(crate) fn row_ident_of(key: &[u8]) -> Option<StorageRowKey> {
	RowKey::decode(&EncodedKey::new(key)).map(StorageRowKey::from)
}

pub(crate) fn row_key_for(storage: StorageId, row: i64) -> EncodedKey {
	RowKey::encoded(storage, RowNumber(row_from_sql(row)))
}

pub(crate) fn partitioned_ident_of(key: &[u8]) -> Option<StoragePartitionedRowKey> {
	PartitionedRowKey::decode(&EncodedKey::new(key)).map(StoragePartitionedRowKey::from)
}

pub(crate) fn partitioned_key_for(storage: StorageId, partition_hi: i64, partition_lo: i64, row: i64) -> EncodedKey {
	let ident = StoragePartitionedRowKey::from_halves(
		partition_half_from_sql(partition_hi),
		partition_half_from_sql(partition_lo),
		RowNumber(row_from_sql(row)),
	);
	PartitionedRowKey::encoded(storage, ident.partition(), ident.row())
}

fn partition_only_of(key: &[u8]) -> Option<Partition> {
	let mut de = KeyDeserializer::from_bytes(key);
	let kind: KeyTag = de.read_u8().ok()?.try_into().ok()?;
	if kind != PartitionedRowKey::TAG {
		return None;
	}
	de.read_object_id().ok()?;
	let partition = de.read_u128().ok()?;
	if !de.is_empty() {
		return None;
	}
	Some(Partition(partition))
}

pub(crate) fn row_to_sql(row: u64) -> i64 {
	((!row) ^ (1u64 << 63)) as i64
}

pub(crate) fn row_from_sql(value: i64) -> u64 {
	!((value as u64) ^ (1u64 << 63))
}

pub(crate) fn partition_half_to_sql(half: u64) -> i64 {
	row_to_sql(half)
}

pub(crate) fn partition_half_from_sql(value: i64) -> u64 {
	row_from_sql(value)
}

fn partition_halves(partition: Partition) -> (i64, i64) {
	(partition_half_to_sql((partition.0 >> 64) as u64), partition_half_to_sql(partition.0 as u64))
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionedBoundary {
	Full(i64, i64, i64),
	PartitionStart(i64, i64),
	Unbounded,
}

fn partitioned_boundary(key: &[u8]) -> PartitionedBoundary {
	if let Some(ident) = partitioned_ident_of(key) {
		return PartitionedBoundary::Full(
			partition_half_to_sql(ident.partition_hi()),
			partition_half_to_sql(ident.partition_lo()),
			row_to_sql(ident.row().0),
		);
	}
	match partition_only_of(key) {
		Some(partition) => {
			let (hi, lo) = partition_halves(partition);
			PartitionedBoundary::PartitionStart(hi, lo)
		}
		None => PartitionedBoundary::Unbounded,
	}
}

fn same_partition_upper_row(prefix: &[u8], end: &[u8], end_excluded: bool) -> Option<Bound<i64>> {
	if prefix_successor(prefix).as_deref() == Some(end) {
		return Some(Bound::Unbounded);
	}
	match partition_prefix_and_row(end) {
		Some((end_prefix, Some(row))) if end_prefix == prefix => Some(if end_excluded {
			Bound::Excluded(row)
		} else {
			Bound::Included(row)
		}),
		_ => None,
	}
}

fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
	let i = prefix.iter().rposition(|&b| b != 0xff)?;
	let mut out = prefix[..i].to_vec();
	out.push(prefix[i] + 1);
	Some(out)
}

fn partition_prefix_and_row(bytes: &[u8]) -> Option<(&[u8], Option<i64>)> {
	if let Some(ident) = partitioned_ident_of(bytes) {
		let split = bytes.len() - 8;
		return Some((&bytes[..split], Some(row_to_sql(ident.row().0))));
	}
	if partition_only_of(bytes).is_some() {
		return Some((bytes, None));
	}
	None
}

pub(crate) enum PartitionedRangeBounds {
	ExactPartition {
		partition_hi: i64,
		partition_lo: i64,
		lower_row: Bound<i64>,
		upper_row: Bound<i64>,
	},
	Open {
		lower: Bound<(i64, i64, i64)>,
		upper: Bound<(i64, i64, i64)>,
	},
}

pub(crate) fn partitioned_range_bounds(start: Bound<&[u8]>, end: Bound<&[u8]>) -> PartitionedRangeBounds {
	let start_excluded = matches!(start, Bound::Excluded(_));
	let start_bytes = match start {
		Bound::Included(k) | Bound::Excluded(k) => Some(k),
		Bound::Unbounded => None,
	};
	let end_bytes = match end {
		Bound::Included(k) | Bound::Excluded(k) => Some(k),
		Bound::Unbounded => None,
	};

	let end_excluded = matches!(end, Bound::Excluded(_));
	if let Some(sb) = start_bytes
		&& let Some((prefix, row)) = partition_prefix_and_row(sb)
		&& let Some(eb) = end_bytes
		&& let Some(upper_row) = same_partition_upper_row(prefix, eb, end_excluded)
		&& let Some(partition) = partition_only_of(prefix)
	{
		let (partition_hi, partition_lo) = partition_halves(partition);
		let lower_row = match row {
			Some(r) if start_excluded => Bound::Excluded(r),
			Some(r) => Bound::Included(r),
			None => Bound::Unbounded,
		};
		return PartitionedRangeBounds::ExactPartition {
			partition_hi,
			partition_lo,
			lower_row,
			upper_row,
		};
	}

	let lower = match start_bytes.map(partitioned_boundary) {
		Some(PartitionedBoundary::Full(hi, lo, row)) => {
			if start_excluded {
				Bound::Excluded((hi, lo, row))
			} else {
				Bound::Included((hi, lo, row))
			}
		}
		Some(PartitionedBoundary::PartitionStart(hi, lo)) => Bound::Included((hi, lo, i64::MIN)),
		_ => Bound::Unbounded,
	};
	let upper = match end_bytes.map(partitioned_boundary) {
		Some(PartitionedBoundary::Full(hi, lo, row)) => {
			if end_excluded {
				Bound::Excluded((hi, lo, row))
			} else {
				Bound::Included((hi, lo, row))
			}
		}
		Some(PartitionedBoundary::PartitionStart(hi, lo)) => Bound::Excluded((hi, lo, i64::MIN)),
		_ => Bound::Unbounded,
	};
	PartitionedRangeBounds::Open {
		lower,
		upper,
	}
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
	partition_hi: i64,
	partition_lo: i64,
	variant_tag: i64,
	key: i64,
	sequence: i64,
) -> EncodedKey {
	StoragePartitionedSeriesKey::from_sql_columns(PartitionedSeriesKeyColumns {
		partition_hi,
		partition_lo,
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
		SqliteSchema::PartitionedSeries => Some(&PARTITIONED_SERIES_SUFFIX_WIDTHS),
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

fn series_columns_of(suffix: &[u8], widths: &[usize]) -> Vec<i64> {
	let mut out = Vec::with_capacity(widths.len());
	let mut at = 0usize;
	for width in widths {
		out.push(series_column(&suffix[at..at + width]));
		at += width;
	}
	out
}

enum SeriesEdge {
	Below,
	Above,
	Columns(Vec<i64>, bool),
	Malformed,
}

fn series_edge(header: &[u8], widths: &[usize], bytes: &[u8]) -> SeriesEdge {
	if !bytes.starts_with(header) {
		return if bytes < header {
			SeriesEdge::Below
		} else {
			SeriesEdge::Above
		};
	}
	let suffix = &bytes[header.len()..];
	let suffix_len: usize = widths.iter().sum();
	if suffix.len() > suffix_len {
		return SeriesEdge::Malformed;
	}
	let mut padded = vec![0u8; suffix_len];
	padded[..suffix.len()].copy_from_slice(suffix);
	SeriesEdge::Columns(series_columns_of(&padded, widths), suffix.len() == suffix_len)
}

pub(crate) enum SeriesRangeBounds {
	Empty,
	Range {
		lower: Bound<Vec<i64>>,
		upper: Bound<Vec<i64>>,
	},
}

pub(crate) fn series_range_bounds(
	header: &[u8],
	widths: &[usize],
	start: Bound<&[u8]>,
	end: Bound<&[u8]>,
) -> Option<SeriesRangeBounds> {
	let lower = match start {
		Bound::Unbounded => Bound::Unbounded,
		Bound::Included(bytes) | Bound::Excluded(bytes) => match series_edge(header, widths, bytes) {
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
		},
	};

	let upper = match end {
		Bound::Unbounded => Bound::Unbounded,
		Bound::Included(bytes) | Bound::Excluded(bytes) => match series_edge(header, widths, bytes) {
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
		},
	};

	Some(SeriesRangeBounds::Range {
		lower,
		upper,
	})
}

#[cfg(test)]
mod tests;
