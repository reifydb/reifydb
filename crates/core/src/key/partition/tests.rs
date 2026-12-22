// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::RangeBounds;

use reifydb_value::value::Value;

use super::PartitionKey;
use crate::{
	interface::catalog::{id::object::TableId, object::ObjectId},
	partition::partition_of_exact_values,
};

#[test]
fn test_roundtrip() {
	let key = PartitionKey {
		object: ObjectId::Table(TableId::persistent(7)),
		partition: partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap(),
	};
	let decoded = PartitionKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn test_partitions_of_object_share_prefix() {
	let object = ObjectId::Table(TableId::persistent(3));
	let range = PartitionKey::full_scan(object).encode();
	let k = PartitionKey::encoded(object, partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap());
	assert!(range.contains(&k));
	let other = PartitionKey::encoded(
		ObjectId::Table(TableId::persistent(4)),
		partition_of_exact_values(&[Value::Utf8("us".to_string())]).unwrap(),
	);
	assert!(!range.contains(&other));
}
