// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::decode_u8;

use super::*;
use crate::{
	interface::catalog::{id::object::TableId, object::ObjectId},
	key::any::MetricKey,
};

#[test]
fn test_storage_key_is_classified_as_metric() {
	let key = MetricStorageKey::encoded(Tier::Buffer, MetricsId::System);
	assert_eq!(KeyTag::of(&key), Some(KeyTag::Metric));
	assert_eq!(decode_u8(key.as_slice()[0]), KeyTag::Metric as u8);
}

#[test]
fn test_storage_key_roundtrip() {
	for tier in [Tier::Buffer, Tier::Persistent] {
		for id in [MetricsId::System, MetricsId::Object(ObjectId::Table(TableId(12345)))] {
			let key = MetricStorageKey::encoded(tier, id);
			assert_eq!(MetricStorageKey::decode(&key), Some(MetricStorageKey::new(tier, id)));
		}
	}
}

#[test]
fn test_prefixes_match_their_own_family_only() {
	let storage = MetricStorageKey::encoded(Tier::Persistent, MetricsId::System);
	assert!(storage.as_slice().starts_with(MetricStorageKey::prefix().as_slice()));
}

#[test]
fn test_byte_order_matches_descending_object_order() {
	let low = MetricStorageKey::encoded(Tier::Buffer, MetricsId::Object(ObjectId::Table(TableId(1))));
	let high = MetricStorageKey::encoded(Tier::Buffer, MetricsId::Object(ObjectId::Table(TableId(2))));
	assert!(high.as_slice() < low.as_slice());

	let buffer = MetricStorageKey::encoded(Tier::Buffer, MetricsId::System);
	let persistent = MetricStorageKey::encoded(Tier::Persistent, MetricsId::System);
	assert!(persistent.as_slice() < buffer.as_slice());
}

#[test]
fn metric_key_order_agrees_with_its_field_list() {
	let ids = [
		MetricsId::System,
		MetricsId::Object(ObjectId::Table(TableId(0))),
		MetricsId::Object(ObjectId::Table(TableId(1))),
		MetricsId::Object(ObjectId::Table(TableId(u64::MAX))),
	];
	let mut keys: Vec<MetricKey> = Vec::new();
	for id in ids {
		for tier in [Tier::Buffer, Tier::Persistent] {
			keys.push(MetricKey::Storage(MetricStorageKey::new(tier, id)));
		}
	}
	for left in &keys {
		for right in &keys {
			assert_eq!(left.cmp(right), left.fields().cmp(&right.fields()), "{left:?} vs {right:?}");
		}
	}
}
