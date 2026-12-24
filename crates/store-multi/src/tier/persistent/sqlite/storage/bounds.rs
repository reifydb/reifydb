// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::bytes::{SHAPE_HEADER_SIZE, read_storage_time};
use reifydb_core::interface::store::EntryKind;
use reifydb_model::key::{
	row::partitioned::StoragePartitionedRowKey,
	series::{StorageSeriesKey, partitioned::StoragePartitionedSeriesKey},
};
use reifydb_value::{util::cowvec::CowVec, value::datetime::DateTime};

use crate::tier::persistent::sqlite::{schema::row_to_sql, series_key::SqliteColumns};

pub(crate) fn expiry_stamp(table: EntryKind, value: Option<&CowVec<u8>>) -> Option<DateTime> {
	match (table, value) {
		(EntryKind::Source(_, _) | EntryKind::PartitionedSource(_, _), Some(row))
			if row.len() >= SHAPE_HEADER_SIZE =>
		{
			read_storage_time(row)
		}
		_ => None,
	}
}

pub(crate) fn resume_bounds<T: Ord>(
	lower: Bound<T>,
	upper: Bound<T>,
	last: Option<T>,
	descending: bool,
) -> (Bound<T>, Bound<T>) {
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

pub(crate) fn bound_shape_of<T>(b: &Bound<T>) -> Bound<()> {
	match b {
		Bound::Included(_) => Bound::Included(()),
		Bound::Excluded(_) => Bound::Excluded(()),
		Bound::Unbounded => Bound::Unbounded,
	}
}

pub(crate) fn partitioned_pair(key: &StoragePartitionedRowKey) -> (Vec<u8>, i64) {
	(key.partition.0.as_bytes().to_vec(), row_to_sql(key.row().0))
}

pub(crate) fn series_triple(key: &StorageSeriesKey) -> (i64, i64, i64) {
	let columns = key.to_sql_columns();
	(columns.variant_tag, columns.key, columns.sequence)
}

pub(crate) fn partitioned_series_columns(key: &StoragePartitionedSeriesKey) -> (Vec<u8>, i64, i64, i64) {
	let columns = key.clone().to_sql_columns();
	(columns.partition, columns.variant_tag, columns.key, columns.sequence)
}

pub(crate) fn bound_value_ref<T>(b: &Bound<T>) -> Option<&T> {
	match b {
		Bound::Included(v) | Bound::Excluded(v) => Some(v),
		Bound::Unbounded => None,
	}
}

pub(crate) fn bound_value<T>(b: Bound<T>) -> Option<T> {
	match b {
		Bound::Included(v) | Bound::Excluded(v) => Some(v),
		Bound::Unbounded => None,
	}
}
