// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::column_block::ColumnStats;
use reifydb_value::value::{Value, blob::Blob};

use super::{deserialize_partition_values, deserialize_stats, serialize_partition_values, serialize_stats};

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

#[test]
fn test_stats_round_trip_preserves_none_min_max() {
	let original = vec![
		ColumnStats {
			column: "value".to_string(),
			min: Some(Value::Int32(-5)),
			max: Some(Value::Int32(9)),
			none_count: 2,
		},
		ColumnStats {
			column: "label".to_string(),
			min: None,
			max: None,
			none_count: 7,
		},
	];
	let decoded = deserialize_stats(&serialize_stats(&original));
	assert_eq!(decoded, original);
}

#[test]
fn test_stats_blob_carries_its_version_byte() {
	let blob = serialize_stats(&[]);
	assert_eq!(blob.as_bytes().first(), Some(&1u8));
}

#[test]
#[should_panic(expected = "unknown column block stats encoding version")]
fn test_stats_with_unknown_version_panics() {
	deserialize_stats(&Blob::from(vec![2u8, 0u8]));
}
