// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	id::{
		buffer::{RingBufferId, SeriesId},
		object::TableId,
	},
	object::ObjectId,
};
use reifydb_value::value::dictionary::DictionaryId;

use super::*;

#[test]
fn test_storage_stats_key_source_roundtrip() {
	let tier = Tier::Buffer;
	let object_id = ObjectId::Table(TableId(12345));
	let id = MetricsId::Object(object_id);

	let key = encode_storage_stats_key(tier, id);
	let decoded = decode_storage_stats_key(&key).unwrap();

	assert_eq!(decoded, (tier, id));
}

#[test]
fn test_storage_stats_key_system_roundtrip() {
	let tier = Tier::Persistent;
	let id = MetricsId::System;

	let key = encode_storage_stats_key(tier, id);
	let decoded = decode_storage_stats_key(&key).unwrap();

	assert_eq!(decoded, (tier, id));
}

#[test]
fn test_storage_stats_key_object_roundtrip_for_every_object_kind() {
	let objects = [
		ObjectId::RingBuffer(RingBufferId(7)),
		ObjectId::Dictionary(DictionaryId(11)),
		ObjectId::Series(SeriesId(13)),
	];

	for object_id in objects {
		let id = MetricsId::Object(object_id);

		let storage_key = encode_storage_stats_key(Tier::Buffer, id);
		let (decoded_tier, decoded_id) = decode_storage_stats_key(&storage_key).unwrap();
		assert_eq!(decoded_tier, Tier::Buffer);
		assert_eq!(decoded_id, id);
	}
}

#[test]
fn test_storage_stats_roundtrip() {
	let stats = MultiStorageMetrics {
		estimated_current_key_bytes: 100,
		estimated_current_value_bytes: 200,
		estimated_historical_key_bytes: 50,
		estimated_historical_value_bytes: 150,
		estimated_current_count: 10,
		estimated_historical_count: 5,
	};

	let encoded = encode_storage_stats(&stats);
	assert_eq!(encoded.len(), STORAGE_STATS_SIZE);

	let decoded = decode_storage_stats(&encoded).unwrap();
	assert_eq!(decoded, stats);
}

#[test]
fn test_key_prefixes() {
	let storage_prefix = storage_stats_key_prefix();

	let storage_key = encode_storage_stats_key(Tier::Buffer, MetricsId::System);
	assert!(storage_key.starts_with(&storage_prefix));
}
