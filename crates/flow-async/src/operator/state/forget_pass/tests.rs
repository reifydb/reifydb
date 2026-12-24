// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice::from_ref};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{key::operator::state::KeyspaceId, state::operator_queue::OperatorQueueAccess};
use reifydb_value::util::hash::Hash128;

use super::{batch::enqueue_forgotten, *};
use crate::operator::state::tests::MockStore;

fn doomed_group() -> GroupId {
	GroupId::hashed(Hash128(7))
}

fn bystander_group() -> GroupId {
	GroupId::hashed(Hash128(8))
}

fn key(group: GroupId, keyspace: KeyspaceId, suffix: u8) -> GroupStateKey {
	let mut bytes = vec![0u8; 16];
	bytes[15] = suffix;
	OperatorStateKey::inner_encoded(group, keyspace, bytes)
}

fn seed(store: &mut MockStore, key: &GroupStateKey) {
	store.state_set(vec![(key.clone(), EncodedPodRow::new(&[0u8]))]).unwrap();
}

fn present(store: &mut MockStore, key: &GroupStateKey) -> bool {
	store.state_get(from_ref(key)).unwrap().pop().flatten().is_some()
}

fn is_queued(store: &mut MockStore, group: GroupId) -> bool {
	queued(store, usize::MAX).unwrap().groups.contains(&group)
}

#[test]
fn forgets_the_data_phase_and_spares_the_identity_phase_of_the_same_group() {
	let mut store = MockStore::default();
	let accumulator = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let mapping = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	seed(&mut store, &accumulator);
	seed(&mut store, &mapping);

	let freed = forget_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert_eq!(freed, 1, "only the data-phase key counts as freed");
	assert!(!present(&mut store, &accumulator), "the accumulator is data phase and must be gone");
	assert!(present(&mut store, &mapping), "the row-number mapping is identity phase and must survive");
}

#[test]
fn forgets_nothing_outside_the_named_group() {
	let mut store = MockStore::default();
	let doomed = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let bystander = key(bystander_group(), KeyspaceId::ACCUMULATOR, 1);
	seed(&mut store, &doomed);
	seed(&mut store, &bystander);

	let freed = forget_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert_eq!(freed, 1);
	assert!(!present(&mut store, &doomed));
	assert!(present(&mut store, &bystander), "a neighbouring group's state must outlive the forget pass");
}

#[test]
fn spares_the_root_group_so_the_due_index_drains_on_its_own() {
	let mut store = MockStore::default();
	let doomed = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let index = key(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT, 1);
	seed(&mut store, &doomed);
	seed(&mut store, &index);

	forget_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert!(present(&mut store, &index), "the root-resident due index must survive a group forget pass");
}

#[test]
fn a_queued_group_round_trips_through_its_key() {
	let mut store = MockStore::default();
	enqueue(&mut store, &[doomed_group()]).unwrap();
	enqueue(&mut store, &[bystander_group()]).unwrap();

	let mut got = queued(&mut store, 256).unwrap().groups;
	got.sort();

	assert_eq!(
		got,
		vec![doomed_group(), bystander_group()],
		"both queued groups must decode back to the ids that were enqueued"
	);
}

#[test]
fn draining_frees_a_queued_group_and_clears_its_queue_entry() {
	let mut store = MockStore::default();
	let accumulator = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	seed(&mut store, &accumulator);
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let freed = drain(&mut store, &mut StoreForgetter, 256).unwrap().freed;

	assert_eq!(freed, 1);
	assert!(!present(&mut store, &accumulator), "the queued group's data must be gone");
	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "a fully drained group must leave the queue");
}

#[test]
fn draining_named_groups_never_consults_the_queue() {
	let mut store = MockStore::default();
	let named = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let unnamed = key(bystander_group(), KeyspaceId::ACCUMULATOR, 1);
	seed(&mut store, &named);
	seed(&mut store, &unnamed);
	enqueue(&mut store, &[doomed_group()]).unwrap();
	enqueue(&mut store, &[bystander_group()]).unwrap();

	let drained = drain_groups(&mut store, &[doomed_group()], &mut StoreForgetter, 256).unwrap();

	assert_eq!(drained.freed, 1);
	assert!(drained.queue_is_empty(), "a named drain has no scan cut, so it must not report leftovers");
	assert!(!present(&mut store, &named), "the named group's data must be gone");
	assert!(present(&mut store, &unnamed), "a group the caller did not name must be left alone");
	assert_eq!(
		queued(&mut store, 256).unwrap().groups,
		vec![bystander_group()],
		"only the named group may leave the queue"
	);
}

#[test]
fn a_group_that_hits_the_budget_stays_queued_for_the_next_tick() {
	let mut store = MockStore::default();
	for i in 0..5 {
		seed(&mut store, &key(doomed_group(), KeyspaceId::ACCUMULATOR, i));
	}
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let freed = drain(&mut store, &mut StoreForgetter, 2).unwrap().freed;

	assert_eq!(freed, 2, "the drain stops at the budget");
	assert_eq!(
		queued(&mut store, 256).unwrap().groups,
		vec![doomed_group()],
		"a partly forgotten group must stay queued"
	);

	let rest = drain(&mut store, &mut StoreForgetter, 256).unwrap().freed;

	assert_eq!(rest, 3, "the next tick takes what the budget deferred");
	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "the group leaves the queue once it is drained");
}

#[test]
fn draining_frees_the_identity_phase_once_the_data_phase_is_gone() {
	let mut store = MockStore::default();
	let accumulator = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let mapping = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	seed(&mut store, &accumulator);
	seed(&mut store, &mapping);
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let freed = drain(&mut store, &mut StoreForgetter, 256).unwrap().freed;

	assert_eq!(freed, 2, "both phases spend from the same budget");
	assert!(!present(&mut store, &accumulator), "the data phase goes first");
	assert!(!present(&mut store, &mapping), "and the identity phase must follow it in the same drain");
	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "a group drained of both phases leaves the queue");
}

#[test]
fn a_budget_spent_on_the_data_phase_defers_identity_to_the_next_tick() {
	let mut store = MockStore::default();
	let mapping = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	for i in 0..2 {
		seed(&mut store, &key(doomed_group(), KeyspaceId::ACCUMULATOR, i));
	}
	seed(&mut store, &mapping);
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let freed = drain(&mut store, &mut StoreForgetter, 2).unwrap().freed;

	assert_eq!(freed, 2, "the budget is spent entirely on data");
	assert!(present(&mut store, &mapping), "identity must survive a tick that could not finish the data");
	assert_eq!(queued(&mut store, 256).unwrap().groups, vec![doomed_group()], "so the group stays queued");

	drain(&mut store, &mut StoreForgetter, 256).unwrap();

	assert!(!present(&mut store, &mapping), "the next tick finds no data left and takes the identity");
}

#[test]
fn a_group_whose_identity_phase_runs_out_of_budget_stays_queued_until_its_identity_is_gone() {
	// A group dequeued before its identity phase finishes is never drained again, so its identity rows leak.
	let mut store = MockStore::default();
	seed(&mut store, &key(doomed_group(), KeyspaceId::ACCUMULATOR, 1));
	let identity: Vec<GroupStateKey> =
		(0..3).map(|i| key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, i)).collect();
	for k in &identity {
		seed(&mut store, k);
	}
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let first = drain(&mut store, &mut StoreForgetter, 2).unwrap();

	assert_eq!(first.freed, 2, "precondition: the data row and one identity row fill the budget");
	assert!(is_queued(&mut store, doomed_group()), "identity rows left behind must keep the group queued");

	for _ in 0..identity.len() {
		drain(&mut store, &mut StoreForgetter, 2).unwrap();
	}

	assert!(identity.iter().all(|k| !present(&mut store, k)), "later drains must finish the identity phase");
	assert!(!is_queued(&mut store, doomed_group()), "and only then dequeue the group");
}

#[test]
fn stops_at_the_budget_and_reports_only_what_it_freed() {
	let mut store = MockStore::default();
	let keys: Vec<GroupStateKey> = (0..5).map(|i| key(doomed_group(), KeyspaceId::ACCUMULATOR, i)).collect();
	for k in &keys {
		seed(&mut store, k);
	}

	let freed = forget_group(&mut store, doomed_group(), &mut StoreForgetter, 2).unwrap();

	assert_eq!(freed, 2, "the forget pass stops at the budget");
	let survivors = keys.iter().filter(|k| present(&mut store, k)).count();
	assert_eq!(survivors, 3, "the keys past the budget are left for the next tick");
}

#[test]
fn forgetting_takes_both_ends_of_the_data_range_and_spares_both_ends_of_the_identity_range() {
	let mut store = MockStore::default();
	let lowest_data = key(doomed_group(), KeyspaceId(0x00), 1);
	let highest_data = key(doomed_group(), KeyspaceId(KeyspaceId::HIGHEST_DATA), 1);
	let lowest_identity = key(doomed_group(), KeyspaceId::NODE_COUNTER, 1);
	let highest_identity = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	for k in [&lowest_data, &highest_data, &lowest_identity, &highest_identity] {
		seed(&mut store, k);
	}

	let freed = forget_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert_eq!(freed, 2, "exactly the two data-phase keys are freed");
	assert!(!present(&mut store, &lowest_data), "keyspace 0x00 is data and must go");
	assert!(!present(&mut store, &highest_data), "the highest data keyspace must go with it");
	assert!(present(&mut store, &lowest_identity), "the identity keyspace nearest the boundary must survive");
	assert!(present(&mut store, &highest_identity), "so must the one furthest from it");
}

#[test]
fn a_group_larger_than_the_budget_still_drains_the_queue_to_empty() {
	let mut store = MockStore::default();
	let keys: Vec<GroupStateKey> = (0..9).map(|i| key(doomed_group(), KeyspaceId::ACCUMULATOR, i)).collect();
	for k in &keys {
		seed(&mut store, k);
	}
	seed(&mut store, &key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1));
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let mut rounds = 0;
	loop {
		let outcome = drain(&mut store, &mut StoreForgetter, 2).unwrap();
		rounds += 1;
		assert!(rounds <= 32, "the drain must converge, not spin on a group it cannot shrink");
		if outcome.queue_is_empty() {
			break;
		}
	}

	assert!(keys.iter().all(|k| !present(&mut store, k)), "every data key must be gone");
	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "and the queue must be empty");
}

#[test]
fn the_forget_pass_scan_never_fetches_an_identity_key() {
	let mut store = MockStore::default();
	for i in 0..3 {
		seed(&mut store, &key(doomed_group(), KeyspaceId::ACCUMULATOR, i));
	}
	for i in 0..2 {
		seed(&mut store, &key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, i));
		seed(&mut store, &key(doomed_group(), KeyspaceId::NODE_COUNTER, i));
	}
	let before = store.rows_visited();

	let freed = forget_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert_eq!(freed, 3, "only the three data keys are forgettable");
	assert_eq!(
		store.rows_visited() - before,
		3,
		"the scan must fetch the three data keys and none of the four identity keys"
	);
}

#[test]
fn the_forget_pass_scan_stops_fetching_at_the_budget() {
	let mut store = MockStore::default();
	for i in 0..12 {
		seed(&mut store, &key(doomed_group(), KeyspaceId::ACCUMULATOR, i));
	}
	let before = store.rows_visited();

	let freed = forget_group(&mut store, doomed_group(), &mut StoreForgetter, 3).unwrap();

	assert_eq!(freed, 3, "the forget pass stops at the budget");
	assert_eq!(
		store.rows_visited() - before,
		4,
		"the scan reads one row past the budget to know the group is not done, never all twelve"
	);
}

#[test]
fn one_drain_forgets_data_and_identity_and_dequeues_the_group() {
	let mut store = MockStore::default();
	let accumulator = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let mapping = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	seed(&mut store, &accumulator);
	seed(&mut store, &mapping);
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let outcome = drain_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert!(!outcome.still_queued, "a fully drained group must not stay queued");
	assert!(!present(&mut store, &accumulator), "the data key must be forgotten");
	assert!(!present(&mut store, &mapping), "the identity key must be forgotten in the same pass");
	assert!(!is_queued(&mut store, doomed_group()), "the queue entry must be removed");
}

#[test]
fn the_drain_partitions_by_keyspace_not_by_scan_order() {
	let mut store = MockStore::default();
	let lowest_data = key(doomed_group(), KeyspaceId(0x00), 1);
	let highest_data = key(doomed_group(), KeyspaceId(KeyspaceId::HIGHEST_DATA), 1);
	let lowest_identity = key(doomed_group(), KeyspaceId::NODE_COUNTER, 1);
	let highest_identity = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	for k in [&lowest_data, &highest_data, &lowest_identity, &highest_identity] {
		seed(&mut store, k);
	}
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let outcome = drain_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert_eq!(outcome.freed, 4, "both data keys and both identity keys are accounted as freed");
	for k in [&lowest_data, &highest_data, &lowest_identity, &highest_identity] {
		assert!(!present(&mut store, k), "every key of a fully drained group must be gone");
	}
}

#[test]
fn the_drain_leaves_a_neighbouring_group_untouched() {
	let mut store = MockStore::default();
	let doomed_data = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let neighbour_data = key(bystander_group(), KeyspaceId::ACCUMULATOR, 1);
	let neighbour_identity = key(bystander_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	for k in [&doomed_data, &neighbour_data, &neighbour_identity] {
		seed(&mut store, k);
	}
	enqueue(&mut store, &[doomed_group()]).unwrap();

	drain_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert!(!present(&mut store, &doomed_data), "the doomed group's data must go");
	assert!(present(&mut store, &neighbour_data), "the neighbour's data must survive");
	assert!(present(&mut store, &neighbour_identity), "so must the neighbour's identity");
}

#[test]
fn a_group_too_large_for_the_budget_falls_back_and_keeps_its_identity() {
	let mut store = MockStore::default();
	let data: Vec<GroupStateKey> = (0..5).map(|i| key(doomed_group(), KeyspaceId::ACCUMULATOR, i)).collect();
	for k in &data {
		seed(&mut store, k);
	}
	let mapping = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	seed(&mut store, &mapping);
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let outcome = drain_group(&mut store, doomed_group(), &mut StoreForgetter, 2).unwrap();

	assert!(outcome.still_queued, "a group that did not fit the budget must stay queued");
	assert!(present(&mut store, &mapping), "identity must survive while data is still pending");
	assert!(is_queued(&mut store, doomed_group()), "the queue entry must survive too");
	let survivors = data.iter().filter(|k| present(&mut store, k)).count();
	assert_eq!(survivors, 3, "the budget bounds how much data one pass forgets");
}

#[test]
fn a_group_whose_identity_alone_exceeds_the_budget_still_makes_progress() {
	let mut store = MockStore::default();
	let identity: Vec<GroupStateKey> =
		(0..5).map(|i| key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, i)).collect();
	for k in &identity {
		seed(&mut store, k);
	}
	let data = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	seed(&mut store, &data);
	enqueue(&mut store, &[doomed_group()]).unwrap();

	let outcome = drain_group(&mut store, doomed_group(), &mut StoreForgetter, 2).unwrap();

	assert!(!present(&mut store, &data), "the fall-back forgets data first even when identity crowds the scan");
	assert!(outcome.freed > 0, "a pass that frees nothing would spin on this group forever");
}

#[derive(Default)]
struct RecordingForgetter {
	seen: Vec<GroupStateKey>,
}

impl Forgetter for RecordingForgetter {
	fn forget(
		&mut self,
		store: &mut dyn StateStore,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError> {
		let keys: Vec<GroupStateKey> = rows.iter().map(|(key, _)| key.clone()).collect();
		self.seen.extend_from_slice(&keys);
		store.state_remove(&keys)
	}
}

#[test]
fn the_forgetter_is_handed_the_data_keys_and_never_an_identity_key() {
	let mut store = MockStore::default();
	let data = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let mapping = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	seed(&mut store, &data);
	seed(&mut store, &mapping);
	enqueue(&mut store, &[doomed_group()]).unwrap();
	let mut forgetter = RecordingForgetter::default();

	drain_group(&mut store, doomed_group(), &mut forgetter, 256).unwrap();

	assert_eq!(forgetter.seen, vec![data], "the forgetter must receive the data key and nothing else");
}

#[test]
fn a_drainable_group_reads_only_its_data_rows_and_still_frees_its_identity() {
	let mut store = MockStore::default();
	let data = key(doomed_group(), KeyspaceId::ACCUMULATOR, 1);
	let mapping = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	seed(&mut store, &data);
	seed(&mut store, &mapping);
	enqueue(&mut store, &[doomed_group()]).unwrap();
	let before = store.rows_visited();

	let outcome = drain_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert_eq!(store.rows_visited() - before, 1, "the sweep must read the one data row and never the identity row");
	assert!(!outcome.still_queued, "a group whose rows all fit one budget must not stay queued");
	assert!(!present(&mut store, &mapping), "the band forget pass must free the identity row the sweep never read");
}

fn third_group() -> GroupId {
	GroupId::hashed(Hash128(9))
}

#[test]
fn the_batched_sweep_visits_groups_in_the_same_order_the_queue_hands_them_over() {
	let mut store = MockStore::default();
	for group in [doomed_group(), bystander_group(), third_group()] {
		seed(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1));
		enqueue(&mut store, &[group]).unwrap();
	}

	let queue = queued(&mut store, 256).unwrap().groups;

	assert_eq!(queue, sweep_order(&queue), "the forget pass queue must already be in sweep order");
}

#[test]
fn a_batch_that_drains_every_queued_group_empties_the_queue_in_one_tick() {
	let mut store = MockStore::default();
	for group in [doomed_group(), bystander_group(), third_group()] {
		seed(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1));
		enqueue(&mut store, &[group]).unwrap();
	}

	let outcome = drain(&mut store, &mut StoreForgetter, 256).unwrap();

	assert_eq!(outcome.freed, 3, "one row from each of the three groups");
	assert!(outcome.still_queued.is_empty(), "nothing may be deferred when the budget covers the whole batch");
	assert!(queued(&mut store, 256).unwrap().groups.is_empty());
}

#[test]
fn a_batch_cut_by_the_budget_leaves_the_cut_group_wholly_unforgotten_and_still_queued() {
	let mut store = MockStore::default();
	let survivors: Vec<GroupStateKey> =
		(0..3).map(|i| key(bystander_group(), KeyspaceId::ACCUMULATOR, i)).collect();
	seed(&mut store, &key(third_group(), KeyspaceId::ACCUMULATOR, 1));
	for k in &survivors {
		seed(&mut store, k);
	}
	enqueue(&mut store, &[third_group()]).unwrap();
	enqueue(&mut store, &[bystander_group()]).unwrap();

	let outcome = drain(&mut store, &mut StoreForgetter, 2).unwrap();

	assert_eq!(outcome.freed, 1, "only the group that fits entirely inside the page is forgotten");
	assert_eq!(outcome.still_queued, vec![bystander_group()], "the cut group must stay queued");
	assert!(survivors.iter().all(|k| present(&mut store, k)), "not one row of the cut group may be forgotten");
}

#[test]
fn a_queued_group_holding_no_rows_still_leaves_the_queue_in_a_batched_drain() {
	let mut store = MockStore::default();
	seed(&mut store, &key(third_group(), KeyspaceId::ACCUMULATOR, 1));
	enqueue(&mut store, &[third_group()]).unwrap();
	enqueue(&mut store, &[doomed_group()]).unwrap();

	drain(&mut store, &mut StoreForgetter, 256).unwrap();

	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "the rowless group must be dequeued too");
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "group id 0 is the root group")]
fn enqueueing_the_root_group_panics() {
	let mut store = MockStore::default();
	enqueue(&mut store, &[GroupId::ROOT]).unwrap();
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "group id 0 is the root group")]
fn forgetting_the_root_group_panics() {
	let mut store = MockStore::default();
	seed(&mut store, &key(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT, 1));
	forget_group(&mut store, GroupId::ROOT, &mut StoreForgetter, 256).unwrap();
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "group id 0 is the root group")]
fn draining_a_root_group_written_straight_into_the_queue_panics() {
	let mut store = MockStore::default();
	seed(&mut store, &key(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT, 1));
	store.operator_queue_push(
		KeyspaceId::OPERATOR_QUEUE_FORGET_PASS,
		vec![(queue_key(GroupId::ROOT), EncodedPodRow::new(&[]))],
	)
	.unwrap();
	drain(&mut store, &mut StoreForgetter, 256).unwrap();
}

#[test]
fn a_forgetting_store_names_a_thousand_sealed_groups_for_the_flush_and_queues_none_of_them() {
	// A state row per group made every flow step copy, classify and apply ~32k writes at a window boundary.
	let mut store = MockStore::default();
	let groups: Vec<GroupId> = (1..=1_000u128).map(|seed| GroupId::hashed(Hash128(seed))).collect();

	enqueue_forgotten(&mut store, &groups).unwrap();

	assert_eq!(
		store.forgotten_at_flush(),
		groups.as_slice(),
		"every sealed group must be named exactly once, or its state outlives the flush"
	);
	assert!(
		store.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_FORGET_PASS, Bound::Unbounded, usize::MAX)
			.unwrap()
			.is_empty(),
		"an at-flush group must never reach the forget pass queue, where a drain would forget it a second time"
	);
	assert!(
		store.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH, Bound::Unbounded, usize::MAX)
			.unwrap()
			.is_empty(),
		"an at-flush group must never be batched, where a drain would forget it a second time"
	);
}

#[test]
fn a_forgetting_store_never_names_the_root_group() {
	// Forgetting the root group would delete the due indexes and the seal ledger at the next flush.
	let mut store = MockStore::default();

	enqueue_forgotten(&mut store, &[GroupId::ROOT, doomed_group()]).unwrap();

	assert_eq!(store.forgotten_at_flush(), &[doomed_group()]);
}

#[test]
fn a_forgetting_store_names_nothing_when_only_the_root_group_is_due() {
	// Naming the root group, even alone, would wipe the seal ledger at the next flush.
	let mut store = MockStore::default();

	enqueue_forgotten(&mut store, &[GroupId::ROOT]).unwrap();

	assert!(store.forgotten_at_flush().is_empty());
}

fn batch_entries(store: &mut MockStore) -> Vec<EncodedKey> {
	store.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH, Bound::Unbounded, usize::MAX)
		.unwrap()
		.into_iter()
		.map(|(key, _)| key)
		.collect()
}

#[test]
fn a_group_partly_drained_stays_at_the_head_and_finishes_on_the_next_pass() {
	// With no cursor the head is the only memory of a pass; a partly drained group that left the head would wait
	// behind every newer group.
	// The big group must sort first: a pass that already spent budget leaves a cut group untouched.
	let mut store = MockStore::default();
	let [big, small] = sweep_order(&[doomed_group(), bystander_group()]).try_into().unwrap();
	for i in 0..4 {
		seed(&mut store, &key(big, KeyspaceId::ACCUMULATOR, i));
	}
	seed(&mut store, &key(small, KeyspaceId::ACCUMULATOR, 1));
	enqueue(&mut store, &[big, small]).unwrap();
	assert_eq!(queued(&mut store, 256).unwrap().groups.len(), 2, "precondition: both groups are queued");

	let first = drain(&mut store, &mut StoreForgetter, 2).unwrap();

	assert_eq!(first.freed, 2, "the first pass spends its whole budget");
	let head = queued(&mut store, 1).unwrap().groups;
	assert!(
		head == [big] && first.still_queued.contains(&head[0]),
		"the head after the pass is a group the pass left unfinished, got {head:?} with {:?} unfinished",
		first.still_queued
	);

	let second = drain(&mut store, &mut StoreForgetter, 256).unwrap();

	assert_eq!(first.freed + second.freed, 5, "the next pass finishes every row the first one left");
	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "and every fully drained group leaves the queue");
}

#[test]
fn a_split_batch_keeps_its_rest_under_its_head_key_and_a_spent_batch_leaves_the_queue() {
	// Re-pushing the rest under a new key would reorder batches; dropping it would leave its groups' rows forever.
	let mut store = MockStore::default();
	let groups = [doomed_group(), bystander_group(), third_group()];
	for group in groups {
		seed(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1));
	}
	batch::enqueue_batches(&mut store, &groups).unwrap();
	let head = batch_entries(&mut store);
	assert_eq!(head.len(), 1, "precondition: three groups make one batch");

	let first = drain(&mut store, &mut StoreForgetter, 2).unwrap();

	assert!(first.more, "a pass that split a batch must report more work");
	assert_eq!(batch_entries(&mut store), head, "the rest of the split batch stays under the head key");
	assert!(
		present(&mut store, &key(third_group(), KeyspaceId::ACCUMULATOR, 1)),
		"a group in the rest is not forgotten before its turn"
	);

	drain(&mut store, &mut StoreForgetter, 256).unwrap();

	assert!(batch_entries(&mut store).is_empty(), "a spent batch leaves the queue");
	assert!(
		groups.iter().all(|group| !present(&mut store, &key(*group, KeyspaceId::ACCUMULATOR, 1))),
		"and every group it named is forgotten"
	);
}

#[test]
fn a_batched_drain_over_an_identity_sweep_frees_identity_rows_without_one_scan_per_group() {
	// Without the whole sweep each queued group costs one more identity range scan, which stalls the data slice
	// behind the pass.
	let mut store = MockStore::serving_identity_sweeps();
	let groups = [doomed_group(), bystander_group(), third_group()];
	for group in groups {
		seed(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1));
		seed(&mut store, &key(group, KeyspaceId::GUEST_ROW_MAPPING, 1));
		enqueue(&mut store, &[group]).unwrap();
	}

	let outcome = drain(&mut store, &mut StoreForgetter, 256).unwrap();

	assert_eq!(
		store.identity_scans(),
		0,
		"a whole sweep already holds every identity key, so no group may be scanned again"
	);
	assert_eq!(outcome.freed, 6, "one data row and one identity row from each of the three groups");
	for group in groups {
		assert!(
			!present(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1)),
			"the data key must be forgotten"
		);
		assert!(
			!present(&mut store, &key(group, KeyspaceId::GUEST_ROW_MAPPING, 1)),
			"the identity key must be forgotten in the same pass"
		);
	}
	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "every drained group must leave the queue");
}

struct MintingForgetter;

impl Forgetter for MintingForgetter {
	fn forget(
		&mut self,
		store: &mut dyn StateStore,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError> {
		// Mirrors the engine, where emitting a remove resolves a row number and so writes a mapping row.
		let mut minted = Vec::new();
		for (data, _) in rows {
			let group = data.group().expect("a swept data key names its group");
			minted.push((key(group, KeyspaceId::GROUP_ROW_MAPPING, 9), EncodedPodRow::new(&[0u8])));
		}
		store.state_set(minted)?;
		let keys: Vec<GroupStateKey> = rows.iter().map(|(key, _)| key.clone()).collect();
		store.state_remove(&keys)
	}
}

#[test]
fn identity_rows_the_forgetter_writes_during_the_pass_are_removed_by_that_pass() {
	// Without the identity read after the forgetter, a mapping row it writes outlives its group forever.
	let mut store = MockStore::serving_identity_sweeps();
	let groups = [doomed_group(), bystander_group(), third_group()];
	for group in groups {
		seed(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1));
		enqueue(&mut store, &[group]).unwrap();
	}

	let outcome = drain(&mut store, &mut MintingForgetter, 256).unwrap();

	assert_eq!(
		store.identity_scans(),
		0,
		"the batched identity read must serve the pass, or the test pins nothing"
	);
	for group in groups {
		assert!(
			!present(&mut store, &key(group, KeyspaceId::GROUP_ROW_MAPPING, 9)),
			"a mapping row written while forgetting must not survive the pass that finishes its group"
		);
	}
	assert_eq!(outcome.freed, 6, "one data row and one written mapping row from each of the three groups");
	assert!(queued(&mut store, 256).unwrap().groups.is_empty(), "every drained group must leave the queue");
}

#[test]
fn the_forgetter_of_an_identity_sweep_is_handed_the_data_keys_and_never_an_identity_key() {
	// Without the split by keyspace the forgetter would be handed row mappings it must never see.
	let mut store = MockStore::serving_identity_sweeps();
	let mut data = Vec::new();
	for group in [doomed_group(), bystander_group(), third_group()] {
		data.push(key(group, KeyspaceId::ACCUMULATOR, 1));
		seed(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1));
		seed(&mut store, &key(group, KeyspaceId::GUEST_ROW_MAPPING, 1));
		seed(&mut store, &key(group, KeyspaceId::NODE_COUNTER, 1));
		enqueue(&mut store, &[group]).unwrap();
	}
	let mut forgetter = RecordingForgetter::default();

	drain(&mut store, &mut forgetter, 256).unwrap();

	forgetter.seen.sort_by(|left, right| left.as_encoded().cmp(right.as_encoded()));
	data.sort_by(|left, right| left.as_encoded().cmp(right.as_encoded()));
	assert_eq!(forgetter.seen, data, "the forgetter must receive the three data keys and nothing else");
}

#[test]
fn a_data_sweep_cut_by_the_budget_falls_back_and_leaves_the_cut_group_wholly_unforgotten() {
	// Without the fallback a cut sweep reads as complete and the cut group leaves the queue with its rows still
	// stored.
	let mut store = MockStore::serving_identity_sweeps();
	let mut survivors: Vec<GroupStateKey> =
		(0..3).map(|i| key(bystander_group(), KeyspaceId::ACCUMULATOR, i)).collect();
	survivors.push(key(bystander_group(), KeyspaceId::GUEST_ROW_MAPPING, 1));
	let fitting =
		[key(third_group(), KeyspaceId::ACCUMULATOR, 1), key(third_group(), KeyspaceId::GUEST_ROW_MAPPING, 1)];
	for k in survivors.iter().chain(&fitting) {
		seed(&mut store, k);
	}
	enqueue(&mut store, &[third_group()]).unwrap();
	enqueue(&mut store, &[bystander_group()]).unwrap();

	let outcome = drain(&mut store, &mut StoreForgetter, 2).unwrap();

	assert_eq!(outcome.still_queued, vec![bystander_group()], "the cut group must stay queued");
	assert!(survivors.iter().all(|k| present(&mut store, k)), "not one row of the cut group may be forgotten");
	assert!(!present(&mut store, &fitting[0]), "the group that fits inside the page must lose its data row");
}

#[test]
fn an_identity_read_cut_by_the_budget_keeps_its_group_queued_until_no_identity_row_is_left() {
	// Without the fallback a cut identity read counts as whole and the group leaves the queue with rows still
	// stored.
	let mut store = MockStore::serving_identity_sweeps();
	let group = doomed_group();
	let mappings: Vec<GroupStateKey> = (0..5).map(|i| key(group, KeyspaceId::GUEST_ROW_MAPPING, i)).collect();
	seed(&mut store, &key(group, KeyspaceId::ACCUMULATOR, 1));
	for mapping in &mappings {
		seed(&mut store, mapping);
	}
	enqueue(&mut store, &[group]).unwrap();

	let first = drain(&mut store, &mut StoreForgetter, 3).unwrap();

	let left = mappings.iter().filter(|mapping| present(&mut store, mapping)).count();
	assert!(left > 0, "the fixture's budget freed every identity row at once, so the cut is held to nothing");
	assert_eq!(first.still_queued, vec![group], "a group with identity rows left must stay queued");
	assert!(is_queued(&mut store, group), "the queue row must outlive a pass that left identity rows behind");

	for _ in 0..5 {
		drain(&mut store, &mut StoreForgetter, 3).unwrap();
	}

	assert!(
		mappings.iter().all(|mapping| !present(&mut store, mapping)),
		"later passes must free every identity row"
	);
	assert!(!is_queued(&mut store, group), "the group must leave the queue once nothing of it is left");
}
