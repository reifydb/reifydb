// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::RangeBounds;

use reifydb_value::value::{Value, partition::Partition};

use super::PartitionKey;
use crate::interface::catalog::{id::object::TableId, object::ObjectId};

#[test]
fn test_roundtrip() {
	let key = PartitionKey {
		object: ObjectId::Table(TableId(7)),
		partition: Partition::of(&[Value::Utf8("us".to_string())]),
	};
	let decoded = PartitionKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded, key);
}

#[test]
fn test_partitions_of_object_share_prefix() {
	let object = ObjectId::Table(TableId(3));
	let range = PartitionKey::full_scan(object).encode();
	let k = PartitionKey::encoded(object, Partition::of(&[Value::Utf8("us".to_string())]));
	assert!(range.contains(&k));
	let other = PartitionKey::encoded(ObjectId::Table(TableId(4)), Partition::of(&[Value::Utf8("us".to_string())]));
	assert!(!range.contains(&other));
}
