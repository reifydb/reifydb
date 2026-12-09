// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::json::from::convert_column_to_data;
use reifydb_value::value::{Value, value_type::ValueType};
use serde_json::json;

#[test]
fn json_column_parse_canonicalizes_floats() {
	// JSON text can spell -0.0, so the column parse must canonicalize or compare splits zero.
	let (_, _, values) = convert_column_to_data("c", ValueType::Float64, vec![json!("-0.0"), json!("1.5")]).unwrap();
	let bits: Vec<u64> = values
		.into_iter()
		.map(|value| match value {
			Value::Float64(value) => value.value().to_bits(),
			other => panic!("a float64 column holds {other:?}"),
		})
		.collect();
	assert_eq!(bits, vec![0.0f64.to_bits(), 1.5f64.to_bits()]);

	let (_, _, values) = convert_column_to_data("c", ValueType::Float32, vec![json!("-0.0"), json!("1.5")]).unwrap();
	let bits: Vec<u32> = values
		.into_iter()
		.map(|value| match value {
			Value::Float32(value) => value.value().to_bits(),
			other => panic!("a float32 column holds {other:?}"),
		})
		.collect();
	assert_eq!(bits, vec![0.0f32.to_bits(), 1.5f32.to_bits()]);
}
