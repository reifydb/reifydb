// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::json::from::convert_column_to_data;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};
use serde_json::json;

#[test]
fn json_column_parse_canonicalizes_floats() {
	// JSON text can spell -0.0 or -NaN; -0.0 must fold to 0.0 and a NaN must become none, never a stored NaN.
	let (_, _, values) = convert_column_to_data(
		"c",
		TypeSpec::bare(ValueType::Float64),
		vec![json!("-0.0"), json!("-NaN"), json!("1.5")],
	)
	.unwrap();
	let bits: Vec<Option<u64>> = values
		.into_iter()
		.map(|value| match value {
			Value::Float64(value) => Some(value.value().to_bits()),
			Value::None {
				..
			} => None,
			other => panic!("a float64 column holds {other:?}"),
		})
		.collect();
	assert_eq!(bits, vec![Some(0.0f64.to_bits()), None, Some(1.5f64.to_bits())]);

	let (_, _, values) = convert_column_to_data(
		"c",
		TypeSpec::bare(ValueType::Float32),
		vec![json!("-0.0"), json!("-NaN"), json!("1.5")],
	)
	.unwrap();
	let bits: Vec<Option<u32>> = values
		.into_iter()
		.map(|value| match value {
			Value::Float32(value) => Some(value.value().to_bits()),
			Value::None {
				..
			} => None,
			other => panic!("a float32 column holds {other:?}"),
		})
		.collect();
	assert_eq!(bits, vec![Some(0.0f32.to_bits()), None, Some(1.5f32.to_bits())]);
}
