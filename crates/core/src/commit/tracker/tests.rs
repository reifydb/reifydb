// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	delta::SetPre,
	interface::catalog::id::buffer::RingBufferId,
	key::row::{RowKey, partitioned::PartitionedRowKey},
};
use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};

use super::*;

const VAULT: StorageId = StorageId::RingBuffer(RingBufferId::persistent(7));

fn set(storage: StorageId, partition: u8) -> Delta {
	Delta::Set {
		key: PartitionedRowKey::new(storage, Partition::from_encoded(&[partition]), RowNumber(1)).into(),
		bytes: EncodedBytes(CowVec::new(Vec::new())),
		pre: SetPre::Absent,
	}
}

fn v(version: u64) -> CommitVersion {
	CommitVersion(version)
}

#[test]
fn a_write_after_the_read_is_reported_for_its_partition_only() {
	let tracker = WriteTracker::new(16, v(10));
	let lease = tracker.register(VAULT);
	tracker.record(v(11), &[set(VAULT, 1)]);
	tracker.release(v(11));
	assert_eq!(
		lease.last_writes(&[Partition::from_encoded(&[1]), Partition::from_encoded(&[2])]),
		vec![v(11), v(10)]
	);
	assert_eq!(lease.released_through(), v(11));
}

#[test]
fn an_out_of_order_older_write_never_lowers_the_last_write() {
	let tracker = WriteTracker::new(16, v(0));
	let lease = tracker.register(VAULT);
	tracker.record(v(12), &[set(VAULT, 1)]);
	tracker.record(v(11), &[set(VAULT, 1)]);
	assert_eq!(lease.last_writes(&[Partition::from_encoded(&[1])]), vec![v(12)]);
}

#[test]
fn a_silent_remove_counts_as_a_write() {
	let tracker = WriteTracker::new(16, v(0));
	let lease = tracker.register(VAULT);
	let key = PartitionedRowKey::new(VAULT, Partition::from_encoded(&[3]), RowNumber(1)).into();
	tracker.record(v(5), &[Delta::remove_silent(key)]);
	assert_eq!(lease.last_writes(&[Partition::from_encoded(&[3])]), vec![v(5)]);
}

#[test]
fn an_evicted_partition_is_never_reported_older_than_its_write() {
	let tracker = WriteTracker::new(2, v(0));
	let lease = tracker.register(VAULT);
	tracker.record(v(100), &[set(VAULT, 1)]);
	tracker.record(v(300), &[set(VAULT, 2)]);
	tracker.record(v(500), &[set(VAULT, 3)]);
	assert_eq!(
		lease.last_writes(&[
			Partition::from_encoded(&[1]),
			Partition::from_encoded(&[2]),
			Partition::from_encoded(&[9])
		]),
		vec![v(100), v(300), v(100)]
	);
}

#[test]
fn a_registration_never_trusts_a_version_received_before_it() {
	let tracker = WriteTracker::new(16, v(0));
	tracker.record(v(40), &[set(VAULT, 1)]);
	let lease = tracker.register(VAULT);
	assert_eq!(
		lease.last_writes(&[Partition::from_encoded(&[1]), Partition::from_encoded(&[2])]),
		vec![v(40), v(40)]
	);
}

#[test]
fn a_row_key_without_a_partition_counts_for_every_partition() {
	let tracker = WriteTracker::new(16, v(0));
	let lease = tracker.register(VAULT);
	tracker.record(v(9), &[Delta::remove_silent(RowKey::new(VAULT, RowNumber(4)).into())]);
	assert_eq!(
		lease.last_writes(&[Partition::from_encoded(&[1]), Partition::from_encoded(&[2])]),
		vec![v(9), v(9)]
	);
}

#[test]
fn an_unregistered_storage_is_not_tracked_and_comes_back_with_a_fresh_seed() {
	let tracker = WriteTracker::new(16, v(0));
	let other = StorageId::RingBuffer(RingBufferId::persistent(8));
	let first = tracker.register(VAULT);
	let second = tracker.register(VAULT);
	tracker.record(v(3), &[set(VAULT, 1), set(other, 1)]);
	drop(first);
	assert_eq!(second.last_writes(&[Partition::from_encoded(&[1])]), vec![v(3)]);
	drop(second);
	tracker.record(v(7), &[set(VAULT, 2)]);
	let again = tracker.register(VAULT);
	assert_eq!(
		again.last_writes(&[Partition::from_encoded(&[1]), Partition::from_encoded(&[2])]),
		vec![v(7), v(7)]
	);
}

#[test]
fn a_detached_tracker_never_moves_its_released_through() {
	let tracker = WriteTracker::detached();
	let lease = tracker.register(VAULT);
	assert_eq!(lease.released_through(), v(0));
}
