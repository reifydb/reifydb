// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::partition::Partition;

use super::*;

#[test]
fn test_a_queue_without_partition_columns_is_one_fifo_at_the_named_partition() {
	let placement = QueuePlacement::new(None, Some(Partition(1)));

	assert_eq!(placement.partition, Queue::UNPARTITIONED);
	assert_eq!(Queue::UNPARTITIONED, Partition(0));
}

#[test]
fn test_the_partition_is_the_full_hash_of_the_partition_values() {
	let hash = Partition(0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210);

	assert_eq!(QueuePlacement::new(Some(hash), None).partition, hash);
}

#[test]
fn test_a_keyed_queue_truncates_the_hash_and_an_unkeyed_one_reports_no_key() {
	let hash = Partition(0x0123_4567_89AB_CDEF_FEDC_BA98_7654_3210);

	assert_eq!(QueuePlacement::new(None, Some(hash)).key_hash, Some(0xFEDC_BA98_7654_3210));
	assert_eq!(QueuePlacement::new(Some(hash), None).key_hash, None);
}
