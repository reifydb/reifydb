// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::RangeBounds;

use reifydb_codec::key::serializer::KeySerializer;

use super::*;
use crate::interface::catalog::id::object::ViewId;

#[test]
fn test_metadata_key_carries_the_partition_hash_and_an_unpartitioned_key_none() {
	let key = RingBufferMetadataKey::of(RingBufferId(42), Some(Partition(0xdead_beef)));
	let decoded = RingBufferMetadataKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded.partition(), Some(Some(Partition(0xdead_beef))));
	assert_eq!(RingBufferMetadataKey::new(RingBufferId(42)).partition(), Some(None));
	assert_eq!(RingBufferMetadataKey::of(RingBufferId(42), None), RingBufferMetadataKey::new(RingBufferId(42)));
}

#[test]
fn test_metadata_key_roundtrip_ringbuffer() {
	let key = RingBufferMetadataKey::of(StorageId::RingBuffer(RingBufferId(42)), Some(Partition(7)));
	assert_eq!(RingBufferMetadataKey::decode(&key.encode()).unwrap(), key);
}

#[test]
fn test_metadata_key_roundtrip_view() {
	let key = RingBufferMetadataKey::of(StorageId::View(ViewId(42)), Some(Partition(7)));
	assert_eq!(RingBufferMetadataKey::decode(&key.encode()).unwrap(), key);
}

#[test]
fn test_full_scan_for_storage_excludes_a_view_with_the_same_id() {
	let range = RingBufferMetadataKey::full_scan_for_storage(RingBufferId(42)).encode();
	let ringbuffer = RingBufferMetadataKey::encoded(RingBufferId(42));
	let view = RingBufferMetadataKey::encoded(ViewId(42));
	assert!(range.contains(&ringbuffer));
	assert!(!range.contains(&view));
}

#[test]
fn test_ring_buffer_key_matches_legacy_byte_layout() {
	for id in [RingBufferId(0), RingBufferId(1), RingBufferId(u64::MAX)] {
		let mut legacy = KeySerializer::with_capacity(9);
		legacy.extend_u8(KeyTag::RingBuffer as u8).extend_u64(id);
		assert_eq!(legacy.to_encoded_key().as_slice(), RingBufferKey::encoded(id).as_slice());
	}
}
