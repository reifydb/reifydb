// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn count_and_head_survive_a_round_trip() {
	let metadata = RingBufferMetadata {
		count: 7,
		head: 4,
	};

	let row = encode_ringbuffer_metadata(&metadata);

	assert_eq!(row.len(), RINGBUFFER_METADATA_WIDTH);
	assert_eq!(decode_ringbuffer_metadata(&row).unwrap(), metadata);
}

#[test]
fn extreme_fields_round_trip_rather_than_being_normalised() {
	let metadata = RingBufferMetadata {
		count: u64::MAX,
		head: u64::MAX,
	};

	assert_eq!(decode_ringbuffer_metadata(&encode_ringbuffer_metadata(&metadata)).unwrap(), metadata);
}

#[test]
fn a_row_of_the_wrong_width_is_rejected_rather_than_misread_as_eviction_bounds() {
	assert!(decode_ringbuffer_metadata(&EncodedPodRow::new(&[0u8; RINGBUFFER_METADATA_WIDTH - 1])).is_err());
	assert!(decode_ringbuffer_metadata(&EncodedPodRow::new(&[0u8; RINGBUFFER_METADATA_WIDTH + 1])).is_err());
	assert!(decode_ringbuffer_metadata(&EncodedPodRow::new(&[0u8; 40])).is_err());
}
