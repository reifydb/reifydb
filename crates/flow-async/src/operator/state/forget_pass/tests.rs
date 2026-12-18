// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice::from_ref};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	key::operator::{
		keyspace::due::{ForgetAtFlush, decode_forget_at_flush},
		state::KeyspaceId,
	},
	state::typed::TypedStateStore,
};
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
	let index = key(GroupId::ROOT, KeyspaceId::ROLLING_AGE_OUT, 1);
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

	let mut got = queued(&mut store, 256, None).unwrap().groups;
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
	assert!(queued(&mut store, 256, None).unwrap().groups.is_empty(), "a fully drained group must leave the queue");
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
		queued(&mut store, 256, None).unwrap().groups,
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
		queued(&mut store, 256, None).unwrap().groups,
		vec![doomed_group()],
		"a partly forgotten group must stay queued"
	);

	let rest = drain(&mut store, &mut StoreForgetter, 256).unwrap().freed;

	assert_eq!(rest, 3, "the next tick takes what the budget deferred");
	assert!(
		queued(&mut store, 256, None).unwrap().groups.is_empty(),
		"the group leaves the queue once it is drained"
	);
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
	assert!(
		queued(&mut store, 256, None).unwrap().groups.is_empty(),
		"a group drained of both phases leaves the queue"
	);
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
	assert_eq!(queued(&mut store, 256, None).unwrap().groups, vec![doomed_group()], "so the group stays queued");

	drain(&mut store, &mut StoreForgetter, 256).unwrap();

	assert!(!present(&mut store, &mapping), "the next tick finds no data left and takes the identity");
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
	let lowest_identity = key(doomed_group(), KeyspaceId::TIMER_INDEX, 1);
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
	assert!(queued(&mut store, 256, None).unwrap().groups.is_empty(), "and the queue must be empty");
}

#[test]
fn the_forget_pass_scan_never_fetches_an_identity_key() {
	let mut store = MockStore::default();
	for i in 0..3 {
		seed(&mut store, &key(doomed_group(), KeyspaceId::ACCUMULATOR, i));
	}
	for i in 0..2 {
		seed(&mut store, &key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, i));
		seed(&mut store, &key(doomed_group(), KeyspaceId::TIMER_INDEX, i));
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
	seed(&mut store, &queue_key(doomed_group()));

	let outcome = drain_group(&mut store, doomed_group(), &mut StoreForgetter, 256).unwrap();

	assert!(!outcome.still_queued, "a fully drained group must not stay queued");
	assert!(!present(&mut store, &accumulator), "the data key must be forgotten");
	assert!(!present(&mut store, &mapping), "the identity key must be forgotten in the same pass");
	assert!(!present(&mut store, &queue_key(doomed_group())), "the queue entry must be removed");
}

#[test]
fn the_drain_partitions_by_keyspace_not_by_scan_order() {
	let mut store = MockStore::default();
	let lowest_data = key(doomed_group(), KeyspaceId(0x00), 1);
	let highest_data = key(doomed_group(), KeyspaceId(KeyspaceId::HIGHEST_DATA), 1);
	let lowest_identity = key(doomed_group(), KeyspaceId::TIMER_INDEX, 1);
	let highest_identity = key(doomed_group(), KeyspaceId::GUEST_ROW_MAPPING, 1);
	for k in [&lowest_data, &highest_data, &lowest_identity, &highest_identity] {
		seed(&mut store, k);
	}
	seed(&mut store, &queue_key(doomed_group()));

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
	seed(&mut store, &queue_key(doomed_group()));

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
	seed(&mut store, &queue_key(doomed_group()));

	let outcome = drain_group(&mut store, doomed_group(), &mut StoreForgetter, 2).unwrap();

	assert!(outcome.still_queued, "a group that did not fit the budget must stay queued");
	assert!(present(&mut store, &mapping), "identity must survive while data is still pending");
	assert!(present(&mut store, &queue_key(doomed_group())), "the queue entry must survive too");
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
	seed(&mut store, &queue_key(doomed_group()));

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
	seed(&mut store, &queue_key(doomed_group()));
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
	seed(&mut store, &queue_key(doomed_group()));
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

	let queue = queued(&mut store, 256, None).unwrap().groups;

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
	assert!(queued(&mut store, 256, None).unwrap().groups.is_empty());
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

	assert!(queued(&mut store, 256, None).unwrap().groups.is_empty(), "the rowless group must be dequeued too");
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
	seed(&mut store, &key(GroupId::ROOT, KeyspaceId::ROLLING_AGE_OUT, 1));
	forget_group(&mut store, GroupId::ROOT, &mut StoreForgetter, 256).unwrap();
}

#[test]
#[cfg(reifydb_assertions)]
#[should_panic(expected = "group id 0 is the root group")]
fn draining_a_root_group_written_straight_into_the_queue_panics() {
	let mut store = MockStore::default();
	seed(&mut store, &key(GroupId::ROOT, KeyspaceId::ROLLING_AGE_OUT, 1));
	seed(&mut store, &queue_key(GroupId::ROOT));
	drain(&mut store, &mut StoreForgetter, 256).unwrap();
}

#[test]
fn a_forgetting_store_names_a_thousand_sealed_groups_in_two_rows_and_queues_none_of_them() {
	// One row per group made every flow step copy, classify and apply ~32k writes at a window boundary.
	let mut store = MockStore::default();
	let groups: Vec<GroupId> = (1..=1_000u128).map(|seed| GroupId::hashed(Hash128(seed))).collect();

	enqueue_forgotten(&mut store, &groups).unwrap();

	let rows = store.state_scan_in::<ForgetAtFlush>(GroupId::ROOT, Bound::Unbounded, None).unwrap();
	assert_eq!(rows.len(), 2, "1000 groups must pack into two at-flush rows of at most 512");
	let mut named: Vec<GroupId> = rows
		.iter()
		.flat_map(|(_, row)| decode_forget_at_flush(row.body()).expect("an at-flush row holds whole group ids"))
		.collect();
	named.sort();
	let mut expected = groups.clone();
	expected.sort();
	assert_eq!(named, expected, "every sealed group must be named exactly once, or its state outlives the flush");
	assert!(
		store.state_scan_in::<ForgetPassQueue>(GroupId::ROOT, Bound::Unbounded, None).unwrap().is_empty(),
		"an at-flush group must never reach the forget pass queue, where a drain would forget it a second time"
	);
}

#[test]
fn a_forgetting_store_never_names_the_root_group() {
	// Forgetting the root group would delete the due indexes and the seal ledger at the next flush.
	let mut store = MockStore::default();

	enqueue_forgotten(&mut store, &[GroupId::ROOT, doomed_group()]).unwrap();

	let rows = store.state_scan_in::<ForgetAtFlush>(GroupId::ROOT, Bound::Unbounded, None).unwrap();
	let named: Vec<GroupId> =
		rows.iter().flat_map(|(_, row)| decode_forget_at_flush(row.body()).unwrap()).collect();
	assert_eq!(named, vec![doomed_group()]);
}

#[test]
fn a_forgetting_store_writes_nothing_when_only_the_root_group_is_due() {
	let mut store = MockStore::default();

	enqueue_forgotten(&mut store, &[GroupId::ROOT]).unwrap();

	assert!(store.state_scan_in::<ForgetAtFlush>(GroupId::ROOT, Bound::Unbounded, None).unwrap().is_empty());
}
