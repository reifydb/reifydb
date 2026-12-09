// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use super::{deserialize_partition_values, serialize_partition_values};

#[test]
fn test_partition_values_round_trip_preserves_value_types() {
	let original = vec![Value::Utf8("us".to_string()), Value::Uint64(1), Value::Int32(-1)];
	let decoded = deserialize_partition_values(&serialize_partition_values(&original));
	assert_eq!(decoded, original);
}

#[test]
fn test_empty_partition_values_round_trip() {
	let decoded = deserialize_partition_values(&serialize_partition_values(&[]));
	assert!(decoded.is_empty());
}
