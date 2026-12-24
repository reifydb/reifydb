// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::catalog_shape;
use reifydb_model::interface::catalog::id::column::ColumnId;
use reifydb_value::value::blob::Blob;

catalog_shape! {
	pub(crate) primary_key {
		id: u64,
		source: u64,
		column_ids: blob,
	}
}

pub(crate) fn serialize_column_ids(column_ids: &[ColumnId]) -> Blob {
	let mut bytes = Vec::new();

	bytes.extend_from_slice(&(column_ids.len() as u64).to_le_bytes());

	for col_id in column_ids {
		bytes.extend_from_slice(&col_id.0.to_le_bytes());
	}

	Blob::from(bytes)
}

pub(crate) fn deserialize_column_ids(blob: &Blob) -> Vec<ColumnId> {
	let bytes = blob.as_bytes();

	let count = u64::from_le_bytes(bytes[0..8].try_into().unwrap()) as usize;

	let mut column_ids = Vec::with_capacity(count);
	for i in 0..count {
		let start = 8 + i * 8;
		let id = u64::from_le_bytes(bytes[start..start + 8].try_into().unwrap());
		column_ids.push(ColumnId(id));
	}

	column_ids
}

#[cfg(test)]
pub mod tests;
