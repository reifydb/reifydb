// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::key::series::{StorageSeriesKey, partitioned::StoragePartitionedSeriesKey};

use super::schema::{row_from_sql, row_to_sql};

const SERIES_VARIANT_TAG_NONE_SQL: i64 = (((!0u8) as i64) << 8) | ((!0u8) as i64);

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SeriesKeyColumns {
	pub(crate) variant_tag: i64,
	pub(crate) key: i64,
	pub(crate) sequence: i64,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct PartitionedSeriesKeyColumns {
	pub(crate) partition_hi: i64,
	pub(crate) partition_lo: i64,
	pub(crate) variant_tag: i64,
	pub(crate) key: i64,
	pub(crate) sequence: i64,
}

pub(crate) trait SqliteColumns {
	type Columns;

	fn to_sql_columns(self) -> Self::Columns;

	fn from_sql_columns(columns: Self::Columns) -> Self;
}

impl SqliteColumns for StorageSeriesKey {
	type Columns = SeriesKeyColumns;

	fn to_sql_columns(self) -> SeriesKeyColumns {
		SeriesKeyColumns {
			variant_tag: series_variant_tag_to_sql(self.variant_tag()),
			key: row_to_sql(self.key()),
			sequence: row_to_sql(self.sequence()),
		}
	}

	fn from_sql_columns(columns: SeriesKeyColumns) -> Self {
		Self::new(
			series_variant_tag_from_sql(columns.variant_tag),
			row_from_sql(columns.key),
			row_from_sql(columns.sequence),
		)
	}
}

impl SqliteColumns for StoragePartitionedSeriesKey {
	type Columns = PartitionedSeriesKeyColumns;

	fn to_sql_columns(self) -> PartitionedSeriesKeyColumns {
		PartitionedSeriesKeyColumns {
			partition_hi: row_to_sql(self.partition_hi()),
			partition_lo: row_to_sql(self.partition_lo()),
			variant_tag: series_variant_tag_to_sql(self.variant_tag()),
			key: row_to_sql(self.key()),
			sequence: row_to_sql(self.sequence()),
		}
	}

	fn from_sql_columns(columns: PartitionedSeriesKeyColumns) -> Self {
		Self::from_halves(
			row_from_sql(columns.partition_hi),
			row_from_sql(columns.partition_lo),
			series_variant_tag_from_sql(columns.variant_tag),
			row_from_sql(columns.key),
			row_from_sql(columns.sequence),
		)
	}
}

fn series_variant_tag_to_sql(variant_tag: Option<u8>) -> i64 {
	match variant_tag {
		Some(tag) => (((!1u8) as i64) << 8) | ((!tag) as i64),
		None => SERIES_VARIANT_TAG_NONE_SQL,
	}
}

fn series_variant_tag_from_sql(value: i64) -> Option<u8> {
	if value == SERIES_VARIANT_TAG_NONE_SQL {
		return None;
	}
	Some(!(value as u8))
}
