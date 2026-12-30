// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec};
use reifydb_macro::catalog_shape;
use reifydb_model::{interface::catalog::column_block::ColumnStats, internal_error};
use reifydb_value::{
	error::ValueError,
	value::{Value, blob::Blob, datetime::DateTime},
};

catalog_shape! {
	pub(crate) column_block {
		id: u64,
		namespace: u64,
		kind: u8,
		source_id: u64,
		source_durability: u8,
		start: u64,
		end: u64,
		partition: blob,
		row_count: u64,
		partition_values: blob,
		newest_time: DateTime,
		stats: blob,
	}
}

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

pub(crate) fn serialize_column_stats(stats: &[ColumnStats]) -> Blob {
	Blob::from(to_allocvec(stats).expect("postcard serialization of column stats is total"))
}

pub(crate) fn deserialize_column_stats(blob: &Blob) -> Result<Vec<ColumnStats>, ValueError> {
	from_bytes(blob.as_bytes())
		.map_err(|error| internal_error!("stored column block stats do not decode: {}", error))
}

#[cfg(test)]
pub mod tests;
