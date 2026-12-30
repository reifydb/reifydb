// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				due::{ForgetPassQueue, ForgetPassQueueKey, TumblingSeal},
				operator_queue::{OPERATOR_QUEUES, OperatorQueueKey, operator_queue_slot},
				row_ttl::RowTtlEntryKey,
				timer::{TimerWheel, TimerWheelKey, timer_id},
			},
			state::{KeyspaceId, group::GroupId},
		},
		typed::direction::{Asc, Desc, TailBytes},
	},
	state::{
		row_ttl::{
			address::{BlockRow, RowAddress},
			block::Block,
		},
		timer::TimerKind,
		typed::SuffixBytes,
	},
};
use reifydb_store_api::operator::operator_queue::map::OperatorQueue;
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::operator_queue::{
	FrozenOperatorQueues, OperatorQueueFlush, OperatorQueueStore,
	coalesce::{OperatorQueueChanges, OperatorQueueDelete},
	metrics::OperatorQueueMetrics,
};

const OP: OperatorId = OperatorId(7);
const OTHER: OperatorId = OperatorId(8);

fn row_ttl_key(due: u64, row: u64) -> Vec<u8> {
	RowTtlEntryKey {
		due: Asc(DateTime::from_order(due)),
		first_row: Asc(RowNumber(row)),
	}
	.to_suffix_bytes()
}

fn wheel_key(due: u64, kind: TimerKind, id: u8) -> Vec<u8> {
	TimerWheelKey {
		due: Asc(DateTime::from_order(due)),
		kind: Asc(kind),
		key: Asc(TailBytes::new(vec![id; 16])),
	}
	.to_suffix_bytes()
}

fn row(body: &[u8]) -> EncodedPodRow {
	EncodedPodRow::new(body)
}

fn block(due: u64, rows: &[u64]) -> EncodedPodRow {
	let due = DateTime::from_order(due);
	let mut rows = rows.iter().map(|row| BlockRow {
		row: RowNumber(*row),
		due,
		partition: None,
		address: RowAddress::Row,
	});
	let mut block = Block::of(due, rows.next().expect("a block holds a row"));
	for row in rows {
		block.put(row);
	}
	block.encode()
}

fn due_lead(due: u64) -> Vec<u8> {
	row_ttl_key(due, 0)[..8].to_vec()
}

#[test]
fn first_is_the_smallest_live_lead_after_pushes_in_random_order() {
	// The outer first key is the earliest due; a wrong order fires a later bucket before an earlier one.
	let store = OperatorQueueStore::default();
	let dues: Vec<u64> = (0..64u64).map(|i| 1_000 + (i * 37) % 64).collect();
	for (row_number, due) in dues.iter().enumerate() {
		store.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(*due, row_number as u64),
			block(*due, &[row_number as u64]),
		);
		let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
		let smallest = dues[..=row_number].iter().min().copied().unwrap();
		let (lead, _) = queue.first().expect("a pushed queue must have a first lead");
		assert_eq!(
			lead.as_slice(),
			due_lead(smallest).as_slice(),
			"first lead must be the smallest due so far"
		);
	}
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 64, "every push is one live entry");
}

#[test]
fn removing_the_last_tail_of_a_lead_removes_the_lead() {
	// An empty inner map left behind makes first() return a dead lead: the exact bug this store removes.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 2), block(10, &[2]));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(20, 3), block(20, &[3]));

	assert_eq!(
		store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1)),
		Some(block(10, &[1]))
	);
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	let (lead, tails) = queue.first().unwrap();
	assert_eq!(lead.as_slice(), due_lead(10).as_slice(), "a lead with a live tail must stay first");
	assert_eq!(tails.len(), 1, "only the removed tail goes");

	assert_eq!(
		store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 2)),
		Some(block(10, &[2]))
	);
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	let (lead, tails) = queue.first().unwrap();
	assert_eq!(lead.as_slice(), due_lead(20).as_slice(), "an emptied lead must vanish so first moves on");
	assert_eq!(tails.len(), 1);

	assert_eq!(
		store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(20, 3)),
		Some(block(20, &[3]))
	);
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert!(queue.first().is_none(), "a queue with no entry must have no lead at all");
	assert!(queue.is_empty());
}

#[test]
fn removing_an_absent_key_changes_nothing() {
	// Replay over a loaded queue removes keys that may already be gone; that must be a no-op.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	assert_eq!(store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 2)), None);
	assert_eq!(store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(30, 1)), None);
	assert_eq!(store.remove(OTHER, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1)), None);
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 1);
	assert_eq!(queue.get(&row_ttl_key(10, 1)), Some(&block(10, &[1])));
}

#[test]
fn a_snapshot_and_the_store_never_see_each_others_later_changes() {
	// A txn copy must not see commits after it was taken, and its own pops must not leak into the store.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(20, 2), block(20, &[2]));
	let mut copy = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);

	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(5, 3), block(5, &[3]));
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(20, 2));
	assert_eq!(copy.entries(), 2, "the copy keeps the entries it was taken with");
	assert!(copy.get(&row_ttl_key(5, 3)).is_none(), "a later push must not show in the copy");
	assert_eq!(copy.get(&row_ttl_key(20, 2)), Some(&block(20, &[2])), "a later remove must not show in the copy");
	assert_eq!(copy.first().unwrap().0.as_slice(), due_lead(10).as_slice());

	assert_eq!(copy.remove(&row_ttl_key(10, 1)), Some(block(10, &[1])));
	copy.push(&row_ttl_key(1, 9), block(1, &[9]));
	let shared = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(
		shared.get(&row_ttl_key(10, 1)),
		Some(&block(10, &[1])),
		"a pop on the copy must not reach the store"
	);
	assert!(shared.get(&row_ttl_key(1, 9)).is_none(), "a push on the copy must not reach the store");
	assert_eq!(shared.first().unwrap().0.as_slice(), due_lead(5).as_slice());
	assert_eq!(shared.entries(), 2);
	assert_eq!(copy.entries(), 2);
}

#[test]
fn queues_of_different_operators_and_types_are_apart() {
	// A queue is keyed by (operator, queue id); a push must never surface under another pair.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	assert!(store.snapshot(OTHER, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).is_empty());
	assert!(store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE).is_empty());
	assert_eq!(store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).entries(), 1);
}

#[test]
#[should_panic]
fn a_non_queue_keyspace_is_refused() {
	// Only the 9 queue ids have a slot; a data keyspace reaching the queue store is a routing bug.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::ACCUMULATOR, &row_ttl_key(10, 1), row(b"a"));
}

#[test]
fn the_unique_map_follows_the_wheel_on_push_rearm_and_remove() {
	// A unique (kind, id) must name exactly its one wheel entry, else a re-arm leaves a stale timer firing.
	let store = OperatorQueueStore::default();
	let id = timer_id(&[3u8; 16]);
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 3), row(b"t"));
	let wheel = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(100)));

	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 3));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(200, TimerKind::Tick, 3), row(b"t"));
	let wheel = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(200)), "re-arm must move the map");
	assert_eq!(wheel.entries(), 1, "a re-armed unique timer has one wheel entry");

	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(300, TimerKind::ForgetPass, 3), row(b"f"));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(300, TimerKind::Seal, 3), row(b"s"));
	let wheel = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::ForgetPass, &id), Some(DateTime::from_order(300)));
	assert_eq!(wheel.unique_due(TimerKind::Seal, &id), None, "a non-unique kind must never enter the map");
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(200)), "kinds are apart");

	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(200, TimerKind::Tick, 3));
	let wheel = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), None, "removing the wheel entry must clear the map");
	assert_eq!(wheel.unique_due(TimerKind::ForgetPass, &id), Some(DateTime::from_order(300)));
}

#[test]
fn removing_a_stale_wheel_entry_keeps_the_newer_unique_due() {
	// Arm then re-arm before the old entry is removed: dropping the old entry must not erase the new due.
	let store = OperatorQueueStore::default();
	let id = timer_id(&[4u8; 16]);
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 4), row(b"t"));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(200, TimerKind::Tick, 4), row(b"t"));
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 4));
	let wheel = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(200)));
}

#[test]
fn the_unique_map_is_part_of_the_snapshot() {
	// The map is cloned with the wheel: a dropped txn copy must leave the shared map untouched.
	let store = OperatorQueueStore::default();
	let id = timer_id(&[5u8; 16]);
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 5), row(b"t"));
	let mut copy = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	copy.remove(&wheel_key(100, TimerKind::Tick, 5));
	copy.push(&wheel_key(400, TimerKind::Tick, 5), row(b"t"));
	assert_eq!(copy.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(400)));
	drop(copy);
	let wheel = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &id), Some(DateTime::from_order(100)));
}

#[test]
fn no_queue_but_the_wheel_keeps_a_unique_map() {
	// A row ttl key whose bytes happen to decode as a wheel key must not feed a unique map.
	let store = OperatorQueueStore::default();
	let bytes = wheel_key(100, TimerKind::Tick, 6);
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE, &bytes, row(b""));
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE);
	assert_eq!(queue.unique_due(TimerKind::Tick, &timer_id(&[6u8; 16])), None);
}

#[test]
fn the_wheels_set_names_exactly_the_operators_with_a_non_empty_wheel() {
	// Dispatch walks only these operators; a missing one never fires, an extra one costs a snapshot.
	let store = OperatorQueueStore::default();
	assert!(!store.has_wheel(OP));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	assert!(!store.has_wheel(OP), "a push to another queue must not mark a wheel");
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Seal, 1), row(b"s"));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(200, TimerKind::Seal, 2), row(b"s"));
	assert!(store.has_wheel(OP));
	assert!(!store.has_wheel(OTHER), "only the operator that pushed a wheel entry may be marked");
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Seal, 1));
	assert!(store.has_wheel(OP), "a wheel with an entry left stays");
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(200, TimerKind::Seal, 2));
	assert!(!store.has_wheel(OP), "an emptied wheel must leave the set");
}

#[test]
fn lead_len_is_the_due_for_due_queues_and_empty_for_forget_queues() {
	// Due queues group by their 8 byte due; forget queues have no due, so one lead holds every group.
	let wheel = wheel_key(100, TimerKind::Tick, 1);
	assert_eq!(<TimerWheel as OperatorQueueKey>::lead_len(&wheel), 8);
	let forget = ForgetPassQueueKey {
		group: Desc(GroupId::hashed(Hash128(9))),
	}
	.to_suffix_bytes();
	assert_eq!(<ForgetPassQueue as OperatorQueueKey>::lead_len(&forget), 0);
	assert_eq!(<TumblingSeal as OperatorQueueKey>::lead_len(&[0u8; 32]), 8);
}

#[test]
fn queue_slots_cover_the_nine_queue_ids_and_nothing_else() {
	// The slot is the array index of a queue; a data id with a slot would route state into the queue store.
	for (index, spec) in OPERATOR_QUEUES.iter().enumerate() {
		assert_eq!(operator_queue_slot(spec.id), Some(index), "{} must map to its own slot", spec.name);
	}
	let mut found = 0;
	for raw in 0..=u8::MAX {
		if operator_queue_slot(KeyspaceId(raw)).is_some() {
			found += 1;
		}
	}
	assert_eq!(found, OPERATOR_QUEUES.len(), "no keyspace outside the queue list may have a slot");
}

#[test]
fn metrics_count_entries_and_bytes_up_on_push_and_down_on_remove() {
	// Queue memory sits outside the resident budget; a counter that only grows reports a leak that is not there.
	let store = OperatorQueueStore::default();
	let a = row_ttl_key(10, 1);
	let b = row_ttl_key(10, 2);
	let (small, other, large) = (block(10, &[1]), block(10, &[2]), block(10, &[1, 100]));
	assert!(large.body().len() > small.body().len(), "precondition: the upsert must change the row size");
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &a, small.clone());
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &b, other.clone());
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	let pushed = a.len() + small.body().len() + b.len() + other.body().len();
	assert_eq!(queue.entries(), 2);
	assert_eq!(queue.bytes(), pushed, "bytes are key plus row per entry");

	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &a, large.clone());
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 2, "an upsert of a live key is not a new entry");
	assert_eq!(
		queue.bytes(),
		pushed - small.body().len() + large.body().len(),
		"an upsert counts the new row size, not both"
	);

	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &a);
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &b);
	let queue = store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(queue.entries(), 0);
	assert_eq!(queue.bytes(), 0, "removing every entry must bring bytes back to zero");
}

#[test]
fn store_metrics_list_every_non_empty_queue_per_operator() {
	// The metric is per (operator, queue); an empty queue reports nothing, a dropped count hides growth.
	let store = OperatorQueueStore::default();
	let key = row_ttl_key(10, 1);
	let payload = block(10, &[1, 2, 3]);
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &key, payload.clone());
	store.push(OTHER, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Seal, 1), row(b""));
	store.push(OTHER, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(200, TimerKind::Seal, 2), row(b""));
	let mut metrics = store.metrics();
	metrics.sort_by_key(|metric| (metric.operator, metric.queue));
	let wheel_bytes = wheel_key(100, TimerKind::Seal, 1).len() * 2;
	assert_eq!(
		metrics,
		vec![
			OperatorQueueMetrics {
				operator: OP,
				queue: KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
				entries: 1,
				rows: 3,
				bytes: key.len() + payload.body().len(),
				memory: store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).memory(),
			},
			OperatorQueueMetrics {
				operator: OTHER,
				queue: KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL,
				entries: 2,
				rows: 2,
				bytes: wheel_bytes,
				memory: store.snapshot(OTHER, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL).memory(),
			},
		]
	);
	assert!(
		metrics.iter().all(|metric| metric.memory > metric.bytes),
		"memory must count more than the stored bytes"
	);
}

fn forget_key(group: u128) -> Vec<u8> {
	ForgetPassQueueKey {
		group: Desc(GroupId::hashed(Hash128(group))),
	}
	.to_suffix_bytes()
}

fn encoded(bytes: &[u8]) -> EncodedKey {
	EncodedKey::new(bytes)
}

fn flush_cycle(store: &OperatorQueueStore) -> Vec<OperatorQueueFlush> {
	// Freeze, diff and settle in the order the flush actor runs them, with no sqlite in between.
	let frozen = store.freeze();
	let flushes = frozen.iter().flat_map(FrozenOperatorQueues::changes).collect();
	store.settle();
	flushes
}

fn changes_of(flushes: &[OperatorQueueFlush], operator: OperatorId, queue: KeyspaceId) -> OperatorQueueChanges {
	// An (operator, queue) pair with nothing to write may be absent; absent means no change.
	flushes.iter()
		.find(|flush| flush.operator == operator && flush.queue == queue)
		.map(|flush| flush.changes.clone())
		.unwrap_or_default()
}

fn entries(queue: &OperatorQueue) -> Vec<(Vec<u8>, EncodedPodRow)> {
	// The full entry list in key order, lead and tail joined back into the stored key.
	let mut out = Vec::new();
	for (lead, tails) in queue.leads().iter() {
		for (tail, row) in tails.iter() {
			let mut key = lead.as_slice().to_vec();
			key.extend_from_slice(tail.as_slice());
			out.push((key, row.clone()));
		}
	}
	out
}

fn covers(delete: &OperatorQueueDelete, key: &[u8]) -> bool {
	// The sqlite meaning of each delete: Lead is every key with that prefix, Range is inclusive.
	match delete {
		OperatorQueueDelete::Lead(lead) => key.starts_with(lead.as_slice()),
		OperatorQueueDelete::Range {
			first,
			last,
		} => key >= first.as_slice() && key <= last.as_slice(),
		OperatorQueueDelete::Key(one) => key == one.as_slice(),
	}
}

fn apply_to_model(model: &mut BTreeMap<Vec<u8>, EncodedPodRow>, changes: &OperatorQueueChanges) {
	// Deletes first, then upserts, as the flush txn runs them.
	for delete in &changes.deletes {
		model.retain(|key, _| !covers(delete, key));
	}
	for (key, row) in &changes.upserts {
		model.insert(key.as_slice().to_vec(), row.clone());
	}
}

#[test]
fn popping_a_whole_lead_gives_one_lead_delete_and_no_upsert() {
	// The hour boundary pops a whole due bucket; one prefix delete must replace 826 row deletes.
	let store = OperatorQueueStore::default();
	for row_number in 0..826u64 {
		store.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10, row_number),
			block(10, &[row_number]),
		);
	}
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(20, 1), block(20, &[1]));
	flush_cycle(&store);

	for row_number in 0..826u64 {
		store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, row_number));
	}
	let flushes = flush_cycle(&store);
	assert_eq!(
		changes_of(&flushes, OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY),
		OperatorQueueChanges {
			deletes: vec![OperatorQueueDelete::Lead(encoded(&due_lead(10)))],
			upserts: Vec::new(),
		},
		"a vanished lead is one prefix delete; the untouched lead 20 must not be written again"
	);
}

#[test]
fn a_live_key_between_popped_tails_splits_the_range() {
	// A range that spans a live key would delete it in sqlite, and the next boot loses that entry.
	let store = OperatorQueueStore::default();
	for row_number in 1..=5u64 {
		store.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10, row_number),
			block(10, &[row_number]),
		);
	}
	flush_cycle(&store);

	for row_number in [1u64, 2, 4, 5] {
		store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, row_number));
	}
	let flushes = flush_cycle(&store);
	assert_eq!(
		changes_of(&flushes, OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).deletes,
		vec![
			OperatorQueueDelete::Range {
				first: encoded(&row_ttl_key(10, 1)),
				last: encoded(&row_ttl_key(10, 2)),
			},
			OperatorQueueDelete::Range {
				first: encoded(&row_ttl_key(10, 4)),
				last: encoded(&row_ttl_key(10, 5)),
			},
		],
		"row 3 is live, so the popped tails must split into two ranges around it"
	);
}

#[test]
fn a_lone_popped_tail_is_a_key_delete() {
	// A single removed tail between live ones has no run to merge with; a range of one is a key.
	let store = OperatorQueueStore::default();
	for row_number in 1..=3u64 {
		store.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10, row_number),
			block(10, &[row_number]),
		);
	}
	flush_cycle(&store);

	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1));
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 3));
	let flushes = flush_cycle(&store);
	assert_eq!(
		changes_of(&flushes, OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).deletes,
		vec![
			OperatorQueueDelete::Key(encoded(&row_ttl_key(10, 1))),
			OperatorQueueDelete::Key(encoded(&row_ttl_key(10, 3)))
		],
	);
}

#[test]
fn a_key_removed_and_pushed_again_in_one_flush_is_never_deleted() {
	// Remove then re-push between two flushes must end present; a delete covering it loses the entry.
	let store = OperatorQueueStore::default();
	for row_number in 1..=3u64 {
		store.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10, row_number),
			block(10, &[row_number]),
		);
	}
	flush_cycle(&store);

	for row_number in 1..=3u64 {
		store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, row_number));
	}
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 2), block(10, &[2, 100]));
	let changes = changes_of(&flush_cycle(&store), OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert!(
		changes.deletes.iter().all(|delete| !covers(delete, &row_ttl_key(10, 2))),
		"no delete may cover the re-pushed key: {:?}",
		changes.deletes
	);
	assert_eq!(changes.upserts, vec![(encoded(&row_ttl_key(10, 2)), block(10, &[2, 100]))]);
}

#[test]
fn a_forget_drain_of_three_head_groups_is_one_range() {
	// Forget queues have an empty lead; a head drain must still be one range, not one delete per group.
	let store = OperatorQueueStore::default();
	let mut keys: Vec<Vec<u8>> = (1..=5u128).map(forget_key).collect();
	for key in &keys {
		store.push(OP, KeyspaceId::OPERATOR_QUEUE_FORGET_PASS, key, row(b""));
	}
	flush_cycle(&store);

	keys.sort();
	for key in &keys[..3] {
		store.remove(OP, KeyspaceId::OPERATOR_QUEUE_FORGET_PASS, key);
	}
	let flushes = flush_cycle(&store);
	assert_eq!(
		changes_of(&flushes, OP, KeyspaceId::OPERATOR_QUEUE_FORGET_PASS),
		OperatorQueueChanges {
			deletes: vec![OperatorQueueDelete::Range {
				first: encoded(&keys[0]),
				last: encoded(&keys[2]),
			}],
			upserts: Vec::new(),
		}
	);
}

#[test]
fn the_snapshot_diff_equals_a_full_entry_compare_after_random_runs() {
	// The o7 stop condition: the imbl diff, replayed on a durable model, must match a full walk every flush.
	let store = OperatorQueueStore::default();
	let mut models: BTreeMap<KeyspaceId, BTreeMap<Vec<u8>, EncodedPodRow>> = BTreeMap::new();
	let queues = [
		KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
		KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL,
		KeyspaceId::OPERATOR_QUEUE_FORGET_PASS,
	];
	let mut seed = 0x9E37_79B9_7F4A_7C15u64;
	let mut next = move |bound: u64| {
		seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
		(seed >> 33) % bound
	};
	for _round in 0..60 {
		for _op in 0..40 {
			let queue = queues[next(3) as usize];
			let (key, payload) = match queue {
				KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY => {
					let (due, first) = (next(6), next(12));
					(row_ttl_key(due, first), block(due, &[first, 100 + next(4)]))
				}
				KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL => {
					let kind = [TimerKind::Seal, TimerKind::Tick][next(2) as usize];
					(wheel_key(next(4), kind, next(6) as u8), row(&[next(4) as u8]))
				}
				_ => (forget_key(next(24) as u128), row(&[next(4) as u8])),
			};
			match next(3) {
				0 => {
					store.remove(OP, queue, &key);
				}
				_ => store.push(OP, queue, &key, payload),
			}
		}
		let flushes = flush_cycle(&store);
		for queue in queues {
			let model = models.entry(queue).or_default();
			let changes = changes_of(&flushes, OP, queue);
			let current = entries(&store.snapshot(OP, queue));
			for delete in &changes.deletes {
				assert!(
					current.iter().all(|(key, _)| !covers(delete, key)),
					"a delete covers a key live at freeze: {delete:?}"
				);
			}
			apply_to_model(model, &changes);
			let walked: Vec<(Vec<u8>, EncodedPodRow)> =
				model.iter().map(|(key, row)| (key.clone(), row.clone())).collect();
			assert_eq!(walked, current, "the durable copy drifted from the queue for {}", queue.name());
		}
	}
}

#[test]
fn a_push_after_the_freeze_waits_for_the_next_flush() {
	// The freeze is one cut: a later push must not join it and must not be lost from the next one.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	let frozen = store.freeze();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 2), block(10, &[2]));
	let first: Vec<OperatorQueueFlush> = frozen.iter().flat_map(FrozenOperatorQueues::changes).collect();
	store.settle();
	assert_eq!(
		changes_of(&first, OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).upserts,
		vec![(encoded(&row_ttl_key(10, 1)), block(10, &[1]))]
	);

	let second = flush_cycle(&store);
	assert_eq!(
		changes_of(&second, OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).upserts,
		vec![(encoded(&row_ttl_key(10, 2)), block(10, &[2]))],
		"the push after the freeze must land in the next flush, and the settled one must not repeat"
	);
}

#[test]
fn pending_is_true_only_while_a_change_waits_for_a_freeze() {
	// The idle flush moves the saved lsn when nothing is pending; an unseen queue change would be skipped.
	let store = OperatorQueueStore::default();
	assert!(!store.pending());
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	assert!(store.pending(), "a push must be pending");
	let frozen = store.freeze();
	assert!(!store.pending(), "a frozen change is in flight, not pending");
	drop(frozen);
	store.settle();
	assert!(!store.pending());
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1));
	assert!(store.pending(), "a remove must be pending");
	flush_cycle(&store);
	store.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1));
	assert!(!store.pending(), "removing an absent key changes nothing, so nothing is pending");
}

#[test]
fn dropping_an_operator_clears_its_queues_and_its_pending_changes() {
	// A dropped operator must leave no entry, no wheel and nothing for the next flush to write back.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Seal, 1), row(b"s"));
	store.push(OTHER, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	store.drop_operator(OP);

	assert!(store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).is_empty());
	assert!(store.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL).is_empty());
	assert!(!store.has_wheel(OP), "a dropped operator's wheel must leave the set");
	assert!(store.metrics().iter().all(|metric| metric.operator != OP));
	let flushes = flush_cycle(&store);
	assert!(flushes.iter().all(|flush| flush.operator != OP), "nothing of the dropped operator may be written");
	assert_eq!(
		store.snapshot(OTHER, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).entries(),
		1,
		"other operators are untouched"
	);
}

#[test]
fn a_drop_between_freeze_and_settle_does_not_hand_the_old_baseline_to_the_new_queue() {
	// The drop marker deletes every row later; a re-pushed key judged unchanged against the old baseline is lost.
	let store = OperatorQueueStore::default();
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	let frozen = store.freeze();
	store.drop_operator(OP);
	store.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 1), block(10, &[1]));
	drop(frozen);
	store.settle();

	let flushes = flush_cycle(&store);
	assert_eq!(
		changes_of(&flushes, OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY).upserts,
		vec![(encoded(&row_ttl_key(10, 1)), block(10, &[1]))],
		"the re-created queue starts from an empty baseline, so its entry must be written again"
	);
}
