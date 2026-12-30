// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_allocvec};
use reifydb_value::{error::ValueError, value::Value};

use crate::error::CatalogError;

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
