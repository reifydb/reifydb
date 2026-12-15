// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::Transaction;

use super::*;
use crate::test_utils::ensure_test_ringbuffer;

#[test]
fn test_saved_metadata_is_found_under_its_own_partition_only() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);
	let metadata = RingBufferMetadata {
		count: 5,
		head: 2,
	};
	let mut tx = Transaction::Admin(&mut txn);
	CatalogStore::save_partition_metadata(&mut tx, &ringbuffer, &[(Some(Partition::from_encoded(&[9])), metadata)])
		.unwrap();

	assert_eq!(
		CatalogStore::find_partition_metadata(&mut tx, &ringbuffer, &[Some(Partition::from_encoded(&[9]))])
			.unwrap()[0],
		Some(metadata)
	);
	assert_eq!(
		CatalogStore::find_partition_metadata(&mut tx, &ringbuffer, &[Some(Partition::from_encoded(&[8]))])
			.unwrap()[0],
		None
	);
}

#[test]
fn test_removed_metadata_disappears_from_the_partition_list() {
	let mut txn = create_test_admin_transaction();
	let ringbuffer = ensure_test_ringbuffer(&mut txn);
	let mut tx = Transaction::Admin(&mut txn);
	let metadata = RingBufferMetadata {
		count: 0,
		head: 0,
	};
	CatalogStore::save_partition_metadata(&mut tx, &ringbuffer, &[(Some(Partition::from_encoded(&[1])), metadata)])
		.unwrap();
	CatalogStore::remove_partition_metadata(&mut tx, &ringbuffer, &[Some(Partition::from_encoded(&[1]))]).unwrap();

	let listed = CatalogStore::list_ringbuffer_partitions(&mut tx, ringbuffer.id.into()).unwrap();
	assert!(listed.iter().all(|entry| entry.partition != Some(Partition::from_encoded(&[1]))));
}
