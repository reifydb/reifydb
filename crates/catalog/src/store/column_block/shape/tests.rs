// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::column_block::ColumnStats, value::stats::ValueRange};
use reifydb_value::value::{Value, blob::Blob};

use super::{
	deserialize_column_stats, deserialize_partition_values, serialize_column_stats, serialize_partition_values,
};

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
fn test_column_stats_round_trip_and_a_corrupt_blob_is_an_error() {
	// A stats blob that failed to decode into an empty list would silently disable pruning on a bad row.
	let stats = vec![ColumnStats {
		column: "x".to_string(),
		range: ValueRange {
			min: Value::Int32(-1),
			max: Value::Utf8("z".to_string()),
		},
	}];
	assert_eq!(deserialize_column_stats(&serialize_column_stats(&stats)).unwrap(), stats);
	assert!(deserialize_column_stats(&serialize_column_stats(&[])).unwrap().is_empty());
	assert!(deserialize_column_stats(&Blob::from(vec![0xff, 0xff, 0xff])).is_err());
}
