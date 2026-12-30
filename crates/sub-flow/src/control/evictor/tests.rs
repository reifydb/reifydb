// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	thread::sleep,
	time::{Duration as StdDuration, Instant},
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	commit::queue::{CommitPull, CommitQueue, CommitQueuePosition},
	event::{EventListener, transaction::PostCommitEvent},
	interface::operator::FlowCheckpoint,
	wal::lsn::Lsn,
};
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	default::flow::LOOKUP_TRACKER_ENTRIES_TESTING,
	delta::{Delta, SetPre},
	interface::catalog::{flow::FlowId, id::object::TableId, storage::StorageId},
	key::{any::TaggedKey, row::RowKey},
};
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock, shutdown::Shutdown};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_store_operator::{config::MemoryOnlyConfig, store::memory_only_operator_store};
use reifydb_value::{
	byte_size::ByteSize,
	util::cowvec::CowVec,
	value::{datetime::DateTime, row_number::RowNumber},
};

use super::{EvictorMessage, FlowQueueEvictor, evict_position};
use crate::commit::tests::sqlite_store;

fn cv(version: u64) -> CommitVersion {
	CommitVersion(version)
}

fn checkpoint_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: cv(version),
		lsn: Lsn::new(version + 1_000),
		head: None,
	}
}

fn store_with_checkpoints(checkpoints: &[(u64, u64)]) -> OperatorStore {
	let store = memory_only_operator_store(MemoryOnlyConfig {});
	for (flow, version) in checkpoints {
		store.checkpoint_set(FlowId(*flow), checkpoint_at(*version)).unwrap();
	}
	store
}

fn queue_with_commits(through: u64) -> (CommitQueue, CommitQueuePosition) {
	let queue = CommitQueue::new(
		ByteSize::from_bytes(u64::MAX),
		true,
		cv(0),
		LOOKUP_TRACKER_ENTRIES_TESTING as usize,
		Clock::Real,
	);
	let position = queue.position("flow");
	position.adopt(cv(0), || {});
	for version in 1..=through {
		let key: TaggedKey = RowKey {
			storage: StorageId::table(TableId::persistent(1)),
			row: RowNumber(version),
		}
		.into();
		queue.on(&PostCommitEvent::new(
			CowVec::new(vec![Delta::Set {
				key,
				bytes: EncodedBytes(CowVec::new(vec![0xAB; 64])),
				pre: SetPre::Absent,
			}]),
			ChangeVersion::from(cv(version)),
			Lsn::new(version),
			DateTime::from_order(version),
			CowVec::new(Vec::new()),
		));
	}
	(queue, position)
}

fn is_behind(queue: &CommitQueue, after: u64, up_to: u64) -> bool {
	matches!(queue.pull(cv(after), cv(up_to), ByteSize::from_mib(1)), CommitPull::Behind { .. })
}

fn await_behind(queue: &CommitQueue, after: u64, up_to: u64) -> bool {
	let deadline = Instant::now() + StdDuration::from_secs(5);
	while Instant::now() < deadline {
		if is_behind(queue, after, up_to) {
			return true;
		}
		sleep(StdDuration::from_millis(5));
	}
	false
}

#[test]
fn the_slowest_flow_checkpoint_bounds_what_is_evicted() {
	// A flow resumes from its checkpoint, so every commit after the lowest one must stay in the queue.
	let store = store_with_checkpoints(&[(1, 3), (2, 8)]);

	assert_eq!(
		evict_position(&store, cv(10)),
		cv(3),
		"evicting past the slowest checkpoint drops commits that flow has not consumed"
	);
}

#[test]
fn eviction_never_passes_the_scan_cursor_even_when_every_checkpoint_is_ahead_of_it() {
	// The supervisor has not scanned past its cursor, so commits above it must never be freed.
	let store = store_with_checkpoints(&[(1, 9), (2, 12)]);

	assert_eq!(
		evict_position(&store, cv(5)),
		cv(5),
		"a checkpoint ahead of the scan cursor must not pull eviction past the cursor"
	);
}

#[test]
fn with_no_checkpoint_the_scan_cursor_is_the_eviction_bound() {
	// Without any flow checkpoint nothing holds the queue, otherwise a database with no flows never frees it.
	let store = store_with_checkpoints(&[]);

	assert_eq!(evict_position(&store, cv(7)), cv(7));
}

#[test]
#[should_panic(expected = "flow queue evictor cannot read the lowest flow checkpoint")]
fn an_unreadable_lowest_checkpoint_stops_instead_of_evicting_to_the_scan_cursor() {
	// A read error must never count as "no checkpoint", otherwise commits a flow still needs are freed.
	let system = ActorSystem::testing(Clock::testing());
	let (store, _guard) = sqlite_store(&system.spawner());
	store.shutdown().unwrap();

	evict_position(&store, cv(7));
}

#[test]
fn an_evict_message_frees_the_queue_through_the_lowest_checkpoint_and_no_further() {
	// The evictor is the only caller that frees the flow position, so a dropped message leaks the queue forever.
	let (queue, position) = queue_with_commits(6);
	let store = store_with_checkpoints(&[(1, 3), (2, 5)]);
	let actor_system = ActorSystem::testing(Clock::testing());
	let handle = actor_system
		.spawner()
		.spawn_maintenance("evictor-test", FlowQueueEvictor::new(store, position.clone()));

	handle.actor_ref()
		.send(EvictorMessage::Evict {
			scan_cursor: cv(6),
		})
		.unwrap_or_else(|_| panic!("the evictor mailbox must accept the message"));

	assert!(
		await_behind(&queue, 2, 6),
		"the evictor must free commits 1..=3, the ones below the lowest checkpoint"
	);
	assert!(
		!is_behind(&queue, 3, 6),
		"commits 4..=6 are above the lowest checkpoint and must stay readable for the slowest flow"
	);
}
