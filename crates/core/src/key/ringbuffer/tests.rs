// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::RangeBounds;

use super::*;
use crate::interface::catalog::id::object::ViewId;

#[test]
fn test_metadata_key_carries_the_partition_and_an_unpartitioned_key_none() {
	let key = RingBufferMetadataKey::of(
		RingBufferId::persistent(42),
		Some(Partition::from_encoded(&u128::to_be_bytes(0xdead_beef))),
	);
	let decoded = RingBufferMetadataKey::decode(&key.encode()).unwrap();
	assert_eq!(decoded.partition(), Some(Partition::from_encoded(&u128::to_be_bytes(0xdead_beef))));
	assert_eq!(RingBufferMetadataKey::new(RingBufferId::persistent(42)).partition(), None);
	assert_eq!(
		RingBufferMetadataKey::of(RingBufferId::persistent(42), None),
		RingBufferMetadataKey::new(RingBufferId::persistent(42))
	);
}

#[test]
fn test_metadata_key_roundtrip_ringbuffer() {
	let key = RingBufferMetadataKey::of(
		StorageId::RingBuffer(RingBufferId::persistent(42)),
		Some(Partition::from_encoded(&[7])),
	);
	assert_eq!(RingBufferMetadataKey::decode(&key.encode()).unwrap(), key);
}

#[test]
fn test_metadata_key_roundtrip_view() {
	let key = RingBufferMetadataKey::of(StorageId::View(ViewId(42)), Some(Partition::from_encoded(&[7])));
	assert_eq!(RingBufferMetadataKey::decode(&key.encode()).unwrap(), key);
}

#[test]
fn test_full_scan_for_storage_excludes_a_view_with_the_same_id() {
	let range = RingBufferMetadataKey::full_scan_for_storage(RingBufferId::persistent(42)).encode();
	let ringbuffer = RingBufferMetadataKey::encoded(RingBufferId::persistent(42));
	let view = RingBufferMetadataKey::encoded(ViewId(42));
	assert!(range.contains(&ringbuffer));
	assert!(!range.contains(&view));
}
