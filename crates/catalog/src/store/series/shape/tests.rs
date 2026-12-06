// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::to_allocvec;
use reifydb_value::value::Value;

use super::{deserialize_encoding_config, serialize_encoding_config};

#[test]
fn test_encoding_config_round_trip_preserves_order_and_types() {
	let config = vec![("b".to_string(), Value::Utf8("x".to_string())), ("a".to_string(), Value::Int32(-1))];
	let bytes = serialize_encoding_config(&config);
	assert_eq!(deserialize_encoding_config("delta", &bytes).unwrap(), config);
}

#[test]
fn test_encoding_config_bytes_are_plain_postcard() {
	let config = vec![("column".to_string(), Value::Utf8("v".to_string()))];
	assert_eq!(serialize_encoding_config(&config), to_allocvec(&config).unwrap());
}
