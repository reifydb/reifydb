// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::partition::Partition;

use super::*;

#[test]
fn test_a_queue_without_partition_columns_is_one_fifo_at_the_named_partition() {
	let placement = QueuePlacement::new(None, Some(1));

	assert_eq!(placement.partition, Queue::UNPARTITIONED);
	assert_eq!(Queue::UNPARTITIONED, Partition::EMPTY);
}

#[test]
fn test_the_partition_is_the_whole_key_of_the_partition_values() {
	// a key past the inline size must stay whole, otherwise two partitions sharing a prefix become one.
	let long: Vec<u8> = (0u8..40).collect();
	for bytes in [&[0x01u8, 0x23, 0x45][..], &long[..]] {
		let partition = Partition::from_encoded(bytes);

		let placement = QueuePlacement::new(Some(partition.clone()), None);

		assert_eq!(placement.partition, partition);
		assert_eq!(placement.partition.as_bytes(), bytes);
	}
}

#[test]
fn test_a_keyed_queue_keeps_its_key_hash_whole_and_an_unkeyed_one_reports_no_key() {
	let partition = Partition::from_encoded(&[0x01, 0x23]);

	assert_eq!(QueuePlacement::new(None, Some(0xFEDC_BA98_7654_3210)).key_hash, Some(0xFEDC_BA98_7654_3210));
	assert_eq!(QueuePlacement::new(Some(partition), None).key_hash, None);
}
