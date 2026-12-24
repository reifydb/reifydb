// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	commit::queue::CommitQueue,
	event::{EventListener, transaction::PostCommitEvent},
};
use reifydb_model::{
	common::{ChangeVersion, SourceVersion},
	delta::{Delta, SetPre},
	interface::catalog::{
		id::{buffer::RingBufferId, object::ViewId},
		storage::StorageId,
	},
	key::row::partitioned::PartitionedRowKey,
};
use reifydb_runtime::context::clock::Clock;
use reifydb_value::{byte_size::ByteSize, util::cowvec::CowVec, value::datetime::DateTime};
use reifydb_wal::lsn::Lsn;

use super::*;

const VAULT: StorageId = StorageId::RingBuffer(RingBufferId::persistent(7));

fn v(version: u64) -> CommitVersion {
	CommitVersion(version)
}

fn at(version: u64) -> LookupAt {
	LookupAt::Commit(v(version))
}

fn layered(base: u64, commit: u64) -> LookupAt {
	LookupAt::Layered {
		view: ViewId(1),
		base: v(base),
		commit: v(commit),
		through: SourceVersion(base),
	}
}

fn row(byte: u8) -> CachedRow {
	Some((RowNumber(1), EncodedBytes(CowVec::new(vec![byte]))))
}

fn queue() -> CommitQueue {
	CommitQueue::new(ByteSize::from_mib(1), false, v(10), 16, Clock::Real)
}

fn commit(queue: &CommitQueue, version: u64, partitions: &[u8]) {
	let deltas = partitions
		.iter()
		.map(|partition| Delta::Set {
			key: PartitionedRowKey::new(VAULT, Partition::from_encoded(&[*partition]), RowNumber(1)).into(),
			bytes: EncodedBytes(CowVec::new(vec![0])),
			pre: SetPre::Absent,
		})
		.collect();
	let at = ChangeVersion {
		commit: v(version),
		source: v(version).into(),
	};
	queue.on(&PostCommitEvent::new(
		CowVec::new(deltas),
		at,
		Lsn::new(version),
		DateTime::default(),
		CowVec::new(Vec::new()),
	));
}

fn commits(queue: &CommitQueue, through: u64, writes: &[(u64, u8)]) {
	for version in 11..=through {
		let partitions: Vec<u8> =
			writes.iter().filter(|(at, _)| *at == version).map(|(_, partition)| *partition).collect();
		commit(queue, version, &partitions);
	}
}

#[test]
fn a_hit_returns_the_row_read_before_when_nothing_was_written_since() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 20, &[(15, 9)]);
	cache.store(v(12), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, at(18), None, &[Partition::from_encoded(&[1])]), vec![Some(row(4))]);
}

#[test]
fn a_write_between_the_read_and_the_wanted_version_forces_a_fresh_read() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 20, &[(15, 1)]);
	cache.store(v(12), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, at(18), None, &[Partition::from_encoded(&[1])]), vec![None]);
}

#[test]
fn a_wanted_version_older_than_the_read_needs_no_write_after_it() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 20, &[(14, 1)]);
	cache.store(v(18), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, at(12), None, &[Partition::from_encoded(&[1])]), vec![None]);
	assert_eq!(cache.hits(&lease, at(16), None, &[Partition::from_encoded(&[1])]), vec![Some(row(4))]);
}

#[test]
fn a_version_above_the_released_through_is_never_served() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 12, &[]);
	commit(&queue, 14, &[2]);
	cache.store(v(11), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, at(12), None, &[Partition::from_encoded(&[1])]), vec![Some(row(4))]);
	assert_eq!(cache.hits(&lease, at(14), None, &[Partition::from_encoded(&[1])]), vec![None]);
}

#[test]
fn a_parked_write_already_blocks_reads_older_than_it() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 12, &[]);
	commit(&queue, 14, &[1]);
	cache.store(v(11), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, at(12), None, &[Partition::from_encoded(&[1])]), vec![None]);
}

#[test]
fn a_version_below_the_lease_floor_goes_to_storage() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 20, &[]);
	cache.store(v(11), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, at(12), Some(v(13)), &[Partition::from_encoded(&[1])]), vec![None]);
	assert_eq!(cache.hits(&lease, at(13), Some(v(13)), &[Partition::from_encoded(&[1])]), vec![Some(row(4))]);
}

#[test]
fn a_full_cache_drops_its_oldest_read() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(2);
	commits(&queue, 20, &[]);
	cache.store(v(11), Partition::from_encoded(&[1]), row(1));
	cache.store(v(11), Partition::from_encoded(&[2]), row(2));
	cache.store(v(11), Partition::from_encoded(&[3]), row(3));
	assert_eq!(
		cache.hits(
			&lease,
			at(19),
			None,
			&[Partition::from_encoded(&[1]), Partition::from_encoded(&[2]), Partition::from_encoded(&[3])]
		),
		vec![None, Some(row(2)), Some(row(3))]
	);
}

#[test]
fn a_layered_read_of_a_partition_its_commit_never_wrote_is_served_from_the_cache() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 20, &[(15, 2)]);
	cache.store(v(12), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, layered(14, 15), None, &[Partition::from_encoded(&[1])]), vec![Some(row(4))]);
}

#[test]
fn a_layered_read_of_a_partition_its_commit_wrote_goes_to_storage() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 20, &[(15, 1)]);
	cache.store(v(17), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, layered(14, 15), None, &[Partition::from_encoded(&[1])]), vec![None]);
}

#[test]
fn a_layered_read_whose_commit_is_above_the_released_through_goes_to_storage() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 14, &[]);
	cache.store(v(12), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, layered(14, 15), None, &[Partition::from_encoded(&[1])]), vec![None]);
}

#[test]
fn a_layered_read_whose_base_is_below_the_lookup_floor_goes_to_storage() {
	let queue = queue();
	let lease = queue.write_tracker().register(VAULT);
	let mut cache = LookupCache::new(16);
	commits(&queue, 20, &[]);
	cache.store(v(11), Partition::from_encoded(&[1]), row(4));
	assert_eq!(cache.hits(&lease, layered(14, 15), Some(v(15)), &[Partition::from_encoded(&[1])]), vec![None]);
	assert_eq!(
		cache.hits(&lease, layered(15, 16), Some(v(15)), &[Partition::from_encoded(&[1])]),
		vec![Some(row(4))]
	);
}
