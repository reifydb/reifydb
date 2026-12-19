// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				due::{ForgetPassQueue, ForgetPassQueueKey, TumblingSeal},
				queue::{QUEUES, QueueKey, queue_slot},
				row_ttl::{PartitionedRowTtlEntry, PartitionedRowTtlEntryKey, RowTtlEntryKey},
				timer::{TimerWheel, TimerWheelKey},
			},
			state::{KeyspaceId, group::GroupId},
		},
		typed::direction::{Asc, Desc},
	},
	state::{timer::TimerKind, typed::SuffixBytes},
};
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::queue::{QueueStore, metrics::QueueMetrics};

const OP: OperatorId = OperatorId(7);
const OTHER: OperatorId = OperatorId(8);

fn row_ttl_key(due: u64, row: u64) -> Vec<u8> {
	RowTtlEntryKey {
		due: Asc(DateTime::from_order(due)),
		row: Asc(RowNumber(row)),
	}
	.to_suffix_bytes()
}

fn wheel_key(due: u64, kind: TimerKind, id: u8) -> Vec<u8> {
	TimerWheelKey {
		due: Asc(DateTime::from_order(due)),
		kind: Asc(kind),
		id: Asc([id; 16]),
	}
	.to_suffix_bytes()
}

fn partitioned_key(partition: &[u8], due: u64, row: u64) -> Vec<u8> {
	PartitionedRowTtlEntryKey {
		partition: Asc(Partition::from_encoded(partition)),
		due: Asc(DateTime::from_order(due)),
		row: Asc(RowNumber(row)),
	}
	.to_suffix_bytes()
}

fn row(body: &[u8]) -> EncodedPodRow {
	EncodedPodRow::new(body)
}

fn due_lead(due: u64) -> Vec<u8> {
	row_ttl_key(due, 0)[..8].to_vec()
}

#[test]
fn first_is_the_smallest_live_lead_after_pushes_in_random_order() {
	// The outer first key is the earliest due; a wrong order fires a later bucket before an earlier one.
	let store = QueueStore::default();
	let dues: Vec<u64> = (0..64u64).map(|i| 1_000 + (i * 37) % 64).collect();
	for (row_number, due) in dues.iter().enumerate() {
		store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(*due, row_number as u64), row(b"r"));
		let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
		let smallest = dues[..=row_number].iter().min().copied().unwrap();
		let (lead, _) = queue.first().expect("a pushed queue must have a first lead");
		assert_eq!(
			lead.as_slice(),
			due_lead(smallest).as_slice(),
			"first lead must be the smallest due so far"
		);
	}
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 64, "every push is one live entry");
}

#[test]
fn removing_the_last_tail_of_a_lead_removes_the_lead() {
	// An empty inner map left behind makes first() return a dead lead: the exact bug this store removes.
	let store = QueueStore::default();
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 1), row(b"a"));
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 2), row(b"b"));
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(20, 3), row(b"c"));

	assert_eq!(store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 1)), Some(row(b"a")));
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	let (lead, tails) = queue.first().unwrap();
	assert_eq!(lead.as_slice(), due_lead(10).as_slice(), "a lead with a live tail must stay first");
	assert_eq!(tails.len(), 1, "only the removed tail goes");

	assert_eq!(store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 2)), Some(row(b"b")));
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	let (lead, tails) = queue.first().unwrap();
	assert_eq!(lead.as_slice(), due_lead(20).as_slice(), "an emptied lead must vanish so first moves on");
	assert_eq!(tails.len(), 1);

	assert_eq!(store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(20, 3)), Some(row(b"c")));
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	assert!(queue.first().is_none(), "a queue with no entry must have no lead at all");
	assert!(queue.is_empty());
}

#[test]
fn removing_an_absent_key_changes_nothing() {
	// Replay over a loaded queue removes keys that may already be gone; that must be a no-op.
	let store = QueueStore::default();
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 1), row(b"a"));
	assert_eq!(store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 2)), None);
	assert_eq!(store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(30, 1)), None);
	assert_eq!(store.remove(OTHER, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 1)), None);
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 1);
	assert_eq!(queue.get(&row_ttl_key(10, 1)), Some(&row(b"a")));
}

#[test]
fn a_snapshot_and_the_store_never_see_each_others_later_changes() {
	// A txn copy must not see commits after it was taken, and its own pops must not leak into the store.
	let store = QueueStore::default();
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 1), row(b"a"));
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(20, 2), row(b"b"));
	let mut copy = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);

	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(5, 3), row(b"c"));
	store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(20, 2));
	assert_eq!(copy.entries(), 2, "the copy keeps the entries it was taken with");
	assert!(copy.get(&row_ttl_key(5, 3)).is_none(), "a later push must not show in the copy");
	assert_eq!(copy.get(&row_ttl_key(20, 2)), Some(&row(b"b")), "a later remove must not show in the copy");
	assert_eq!(copy.first().unwrap().0.as_slice(), due_lead(10).as_slice());

	assert_eq!(copy.remove(&row_ttl_key(10, 1)), Some(row(b"a")));
	copy.push(&row_ttl_key(1, 9), row(b"z"));
	let shared = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	assert_eq!(shared.get(&row_ttl_key(10, 1)), Some(&row(b"a")), "a pop on the copy must not reach the store");
	assert!(shared.get(&row_ttl_key(1, 9)).is_none(), "a push on the copy must not reach the store");
	assert_eq!(shared.first().unwrap().0.as_slice(), due_lead(5).as_slice());
	assert_eq!(shared.entries(), 2);
	assert_eq!(copy.entries(), 2);
}

#[test]
fn queues_of_different_operators_and_types_are_apart() {
	// A queue is keyed by (operator, queue id); a push must never surface under another pair.
	let store = QueueStore::default();
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 1), row(b"a"));
	assert!(store.snapshot(OTHER, KeyspaceId::ROW_TTL_ENTRY).is_empty());
	assert!(store.snapshot(OP, KeyspaceId::JOIN_FORGET_DUE).is_empty());
	assert_eq!(store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY).entries(), 1);
}

#[test]
#[should_panic]
fn a_non_queue_keyspace_is_refused() {
	// Only the 9 queue ids have a slot; a data keyspace reaching the queue store is a routing bug.
	let store = QueueStore::default();
	store.push(OP, KeyspaceId::ACCUMULATOR, &row_ttl_key(10, 1), row(b"a"));
}

#[test]
fn the_unique_map_follows_the_wheel_on_push_rearm_and_remove() {
	// A unique (kind, id) must name exactly its one wheel entry, else a re-arm leaves a stale timer firing.
	let store = QueueStore::default();
	let id = [3u8; 16];
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 3), row(b"t"));
	let wheel = store.snapshot(OP, KeyspaceId::TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(100)));

	store.remove(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 3));
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(200, TimerKind::Tick, 3), row(b"t"));
	let wheel = store.snapshot(OP, KeyspaceId::TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(200)), "re-arm must move the map");
	assert_eq!(wheel.entries(), 1, "a re-armed unique timer has one wheel entry");

	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(300, TimerKind::ForgetPass, 3), row(b"f"));
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(300, TimerKind::Seal, 3), row(b"s"));
	let wheel = store.snapshot(OP, KeyspaceId::TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::ForgetPass, &id), Some(DateTime::from_order(300)));
	assert_eq!(wheel.unique_due(TimerKind::Seal, &id), None, "a non-unique kind must never enter the map");
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(200)), "kinds are apart");

	store.remove(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(200, TimerKind::Tick, 3));
	let wheel = store.snapshot(OP, KeyspaceId::TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), None, "removing the wheel entry must clear the map");
	assert_eq!(wheel.unique_due(TimerKind::ForgetPass, &id), Some(DateTime::from_order(300)));
}

#[test]
fn removing_a_stale_wheel_entry_keeps_the_newer_unique_due() {
	// Arm then re-arm before the old entry is removed: dropping the old entry must not erase the new due.
	let store = QueueStore::default();
	let id = [4u8; 16];
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 4), row(b"t"));
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(200, TimerKind::Tick, 4), row(b"t"));
	store.remove(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 4));
	let wheel = store.snapshot(OP, KeyspaceId::TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(200)));
}

#[test]
fn the_unique_map_is_part_of_the_snapshot() {
	// The map is cloned with the wheel: a dropped txn copy must leave the shared map untouched.
	let store = QueueStore::default();
	let id = [5u8; 16];
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 5), row(b"t"));
	let mut copy = store.snapshot(OP, KeyspaceId::TIMER_WHEEL);
	copy.remove(&wheel_key(100, TimerKind::Tick, 5));
	copy.push(&wheel_key(400, TimerKind::Tick, 5), row(b"t"));
	assert_eq!(copy.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(400)));
	drop(copy);
	let wheel = store.snapshot(OP, KeyspaceId::TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(100)));
}

#[test]
fn no_queue_but_the_wheel_keeps_a_unique_map() {
	// A row ttl key whose bytes happen to decode as a wheel key must not feed a unique map.
	let store = QueueStore::default();
	let bytes = wheel_key(100, TimerKind::Tick, 6);
	store.push(OP, KeyspaceId::JOIN_FORGET_DUE, &bytes, row(b""));
	let queue = store.snapshot(OP, KeyspaceId::JOIN_FORGET_DUE);
	assert_eq!(queue.unique_due(TimerKind::Tick, &[6u8; 16]), None);
}

#[test]
fn the_wheels_set_names_exactly_the_operators_with_a_non_empty_wheel() {
	// Dispatch walks only these operators; a missing one never fires, an extra one costs a snapshot.
	let store = QueueStore::default();
	assert!(store.wheels().is_empty());
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &row_ttl_key(10, 1), row(b"a"));
	assert!(store.wheels().is_empty(), "a push to another queue must not mark a wheel");
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Seal, 1), row(b"s"));
	store.push(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(200, TimerKind::Seal, 2), row(b"s"));
	assert_eq!(store.wheels(), vec![OP]);
	store.remove(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Seal, 1));
	assert_eq!(store.wheels(), vec![OP], "a wheel with an entry left stays");
	store.remove(OP, KeyspaceId::TIMER_WHEEL, &wheel_key(200, TimerKind::Seal, 2));
	assert!(store.wheels().is_empty(), "an emptied wheel must leave the set");
}

#[test]
fn lead_len_cuts_a_partitioned_key_after_partition_and_due() {
	// Callers range one partition by its prefix; a cut inside the partition mixes partitions in one lead.
	let long: Vec<u8> = (0..200u16).map(|i| (i % 7) as u8).collect();
	for partition in [&[][..], &[9u8][..], &[0u8, 0, 1][..], &long[..]] {
		let key = partitioned_key(partition, 77, 5);
		let lead = <PartitionedRowTtlEntry as QueueKey>::lead_len(&key);
		let same_lead = partitioned_key(partition, 77, 6);
		let other_due = partitioned_key(partition, 78, 5);
		assert_eq!(lead, key.len() - 8, "the tail is the 8 byte row number");
		assert_eq!(&key[..lead], &same_lead[..lead], "rows of one partition and due share a lead");
		assert_ne!(&key[..lead], &other_due[..lead], "another due is another lead");
		assert_eq!(&key[lead - 8..lead], &due_lead(77)[..], "the due ends the lead");
	}
	let short = partitioned_key(&[1], 77, 5);
	let longer = partitioned_key(&[1, 2], 77, 5);
	let cut_short = <PartitionedRowTtlEntry as QueueKey>::lead_len(&short);
	let cut_longer = <PartitionedRowTtlEntry as QueueKey>::lead_len(&longer);
	assert_ne!(&short[..cut_short], &longer[..cut_longer], "a partition and its extension never share a lead");
}

#[test]
fn lead_len_is_the_due_for_due_queues_and_empty_for_forget_queues() {
	// Due queues group by their 8 byte due; forget queues have no due, so one lead holds every group.
	let wheel = wheel_key(100, TimerKind::Tick, 1);
	assert_eq!(<TimerWheel as QueueKey>::lead_len(&wheel), 8);
	let forget = ForgetPassQueueKey {
		group: Desc(GroupId::hashed(Hash128(9))),
	}
	.to_suffix_bytes();
	assert_eq!(<ForgetPassQueue as QueueKey>::lead_len(&forget), 0);
	assert_eq!(<TumblingSeal as QueueKey>::lead_len(&[0u8; 32]), 8);
}

#[test]
fn queue_slots_cover_the_nine_queue_ids_and_nothing_else() {
	// The slot is the array index of a queue; a data id with a slot would route state into the queue store.
	for (index, spec) in QUEUES.iter().enumerate() {
		assert_eq!(queue_slot(spec.id), Some(index), "{} must map to its own slot", spec.name);
	}
	let mut found = 0;
	for raw in 0..=u8::MAX {
		if queue_slot(KeyspaceId(raw)).is_some() {
			found += 1;
		}
	}
	assert_eq!(found, QUEUES.len(), "no keyspace outside the queue list may have a slot");
	assert_eq!(queue_slot(KeyspaceId::TIMER_INDEX), None);
	assert_eq!(queue_slot(KeyspaceId::FORGET_CURSOR), None);
	assert_eq!(queue_slot(KeyspaceId::FORGET_AT_FLUSH), None);
}

#[test]
fn metrics_count_entries_and_bytes_up_on_push_and_down_on_remove() {
	// Queue memory sits outside the resident budget; a counter that only grows reports a leak that is not there.
	let store = QueueStore::default();
	let a = row_ttl_key(10, 1);
	let b = row_ttl_key(10, 2);
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &a, row(b"abc"));
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &b, row(b"de"));
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	let pushed = a.len() + 3 + b.len() + 2;
	assert_eq!(queue.entries(), 2);
	assert_eq!(queue.bytes(), pushed, "bytes are key plus row per entry");

	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &a, row(b"abcdef"));
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 2, "an upsert of a live key is not a new entry");
	assert_eq!(queue.bytes(), pushed + 3, "an upsert counts the new row size, not both");

	store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &a);
	store.remove(OP, KeyspaceId::ROW_TTL_ENTRY, &b);
	let queue = store.snapshot(OP, KeyspaceId::ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 0);
	assert_eq!(queue.bytes(), 0, "removing every entry must bring bytes back to zero");
}

#[test]
fn store_metrics_list_every_non_empty_queue_per_operator() {
	// The metric is per (operator, queue); an empty queue reports nothing, a dropped count hides growth.
	let store = QueueStore::default();
	let key = row_ttl_key(10, 1);
	store.push(OP, KeyspaceId::ROW_TTL_ENTRY, &key, row(b"abc"));
	store.push(OTHER, KeyspaceId::TIMER_WHEEL, &wheel_key(100, TimerKind::Seal, 1), row(b""));
	store.push(OTHER, KeyspaceId::TIMER_WHEEL, &wheel_key(200, TimerKind::Seal, 2), row(b""));
	let mut metrics = store.metrics();
	metrics.sort_by_key(|metric| (metric.operator, metric.queue));
	let wheel_bytes = wheel_key(100, TimerKind::Seal, 1).len() * 2;
	assert_eq!(
		metrics,
		vec![
			QueueMetrics {
				operator: OP,
				queue: KeyspaceId::ROW_TTL_ENTRY,
				entries: 1,
				bytes: key.len() + 3,
			},
			QueueMetrics {
				operator: OTHER,
				queue: KeyspaceId::TIMER_WHEEL,
				entries: 2,
				bytes: wheel_bytes,
			},
		]
	);
}
