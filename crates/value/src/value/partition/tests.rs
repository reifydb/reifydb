// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn test_deterministic() {
	let a = Partition::of(&[Value::Utf8("us".to_string())]);
	let b = Partition::of(&[Value::Utf8("us".to_string())]);
	assert_eq!(a, b, "same values must hash to the same partition");
}

#[test]
fn test_distinct_values_distinct_partition() {
	let us = Partition::of(&[Value::Utf8("us".to_string())]);
	let eu = Partition::of(&[Value::Utf8("eu".to_string())]);
	assert_ne!(us, eu, "different values should (overwhelmingly) hash differently");
}

#[test]
fn test_multi_column() {
	let a = Partition::of(&[Value::Utf8("us".to_string()), Value::Uint64(1)]);
	let b = Partition::of(&[Value::Utf8("us".to_string()), Value::Uint64(2)]);
	assert_ne!(a, b);
}
