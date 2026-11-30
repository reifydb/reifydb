// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec, to_extend};
use reifydb_core::interface::catalog::column_block::ColumnStats;
use reifydb_macro::catalog_shape;
use reifydb_value::value::{Value, blob::Blob};

catalog_shape! {
	pub(crate) column_block {
		id: u64,
		namespace: u64,
		kind: u8,
		source_id: u64,
		start: u64,
		end: u64,
		partition_hi: u64?,
		partition_lo: u64?,
		read_version: u64,
		row_count: u64,
		partition_values: blob,
		stats: blob,
	}
}

const STATS_ENCODING_V1: u8 = 1;

pub(crate) fn serialize_partition_values(values: &[Value]) -> Blob {
	Blob::from(to_allocvec(values).expect("postcard serialization of a Value is total"))
}

pub(crate) fn deserialize_partition_values(blob: &Blob) -> Vec<Value> {
	let bytes = blob.as_bytes();
	if bytes.is_empty() {
		return Vec::new();
	}
	from_bytes(bytes).expect("stored column block partition values must decode")
}

pub(crate) fn serialize_stats(stats: &[ColumnStats]) -> Blob {
	let mut bytes = vec![STATS_ENCODING_V1];
	bytes = to_extend(stats, bytes).expect("postcard serialization of ColumnStats is total");
	Blob::from(bytes)
}

pub(crate) fn deserialize_stats(blob: &Blob) -> Vec<ColumnStats> {
	let Some((version, rest)) = blob.as_bytes().split_first() else {
		return Vec::new();
	};
	assert_eq!(*version, STATS_ENCODING_V1, "unknown column block stats encoding version {version}");
	from_bytes(rest).expect("stored column block stats must decode")
}

#[cfg(test)]
pub mod tests;
