// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec};
use reifydb_macro::catalog_shape;
use reifydb_value::value::{Value, blob::Blob, datetime::DateTime};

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
		row_count: u64,
		partition_values: blob,
		newest_updated_at: DateTime,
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

#[cfg(test)]
pub mod tests;
