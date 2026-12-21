// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec};
use reifydb_macro::catalog_shape;
use reifydb_value::{error::ValueError, value::Value};

use crate::error::CatalogError;

catalog_shape! {
	pub(crate) series {
		id: u64,
		namespace: u64,
		name: utf8,
		tag: u64,
		key_column: utf8,
		key_kind: u8,
		precision: u8,
		primary_key: u64,
		partition_by: utf8,
		ts: utf8,
		time_domain: u8,
		encoding_name: utf8?,
		encoding_config: blob,
		row_shape: u32,
	}

	pub(crate) series_namespace {
		id: u64,
		name: utf8,
	}
}

pub fn serialize_encoding_config(config: &[(String, Value)]) -> Vec<u8> {
	to_allocvec(config).expect("postcard serialization of an encoding config is total")
}

pub fn deserialize_encoding_config(name: &str, bytes: &[u8]) -> Result<Vec<(String, Value)>, ValueError> {
	from_bytes(bytes).map_err(|e| {
		CatalogError::SeriesEncodingConfigCorrupt {
			name: name.to_string(),
			reason: e.to_string(),
		}
		.into()
	})
}

#[cfg(test)]
mod tests;
