// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::row_number::RowNumber;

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
	let change = RingChange {
		seen: RingBufferMetadata::default(),
		written: metadata,
		peak: metadata.count,
		lowest_added: Some(RowNumber(metadata.head)),
		pushed_out: false,
	};
	CatalogStore::merge_ring_metadata(&mut tx, &ringbuffer, vec![(Some(Partition::from_encoded(&[9])), change)])
		.unwrap();

	assert_eq!(
		CatalogStore::find_partition_metadata_untracked(
			&mut tx,
			&ringbuffer,
			&[Some(Partition::from_encoded(&[9]))]
		)
		.unwrap()[0],
		Some(metadata)
	);
	assert_eq!(
		CatalogStore::find_partition_metadata_untracked(
			&mut tx,
			&ringbuffer,
			&[Some(Partition::from_encoded(&[8]))]
		)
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
	tx.set(vec![(
		RingBufferMetadataKey::of(ringbuffer.id, Some(Partition::from_encoded(&[1]))).into(),
		encode_ringbuffer_metadata(&metadata).into_bytes(),
	)])
	.unwrap();
	CatalogStore::remove_partition_metadata(&mut tx, &ringbuffer, &[Some(Partition::from_encoded(&[1]))]).unwrap();

	let listed = CatalogStore::list_ringbuffer_partitions(&mut tx, ringbuffer.id.into()).unwrap();
	assert!(listed.iter().all(|entry| entry.partition != Some(Partition::from_encoded(&[1]))));
}
