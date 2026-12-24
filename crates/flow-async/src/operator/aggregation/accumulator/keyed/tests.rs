// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_model::{
	key::operator::state::{KeyspaceId, group::GroupId, group_key::GroupStateRange},
	state::timer::StateStore,
};
use reifydb_testing::sdk::state_store::MemoryStateStore;
use reifydb_value::{
	util::hash::Hash128,
	value::{Value, value_type::ValueType},
};

use super::{Extreme, KeyedExtremum};

fn group() -> GroupId {
	GroupId::hashed(Hash128(7))
}

fn int(v: i64) -> Value {
	Value::Int64(v)
}

fn rows(store: &mut MemoryStateStore) -> usize {
	store.state_page(
		GroupStateRange::Keyspace {
			group: group(),
			keyspace: KeyspaceId::EXTREMUM,
			start: Bound::Unbounded,
			end: Bound::Unbounded,
		},
		None,
	)
	.expect("the extremum keyspace pages")
	.len()
}

fn settle(extremum: &mut KeyedExtremum, store: &mut MemoryStateStore, extreme: Extreme) {
	extremum.settle(store, group(), 0, extreme, Some(&ValueType::Int64)).expect("settle");
}

#[test]
fn an_add_records_a_plus_one_delta_and_moves_current_only_when_it_wins() {
	// A delta lost here never reaches the keyspace, so a later removal would underflow its count.
	let mut min = KeyedExtremum::default();
	for v in [3, 1, 2, 1] {
		min.add(Extreme::Min, &int(v));
	}
	assert_eq!(min.current, Some(int(1)));
	assert_eq!(min.n, 4);
	assert!(!min.lost);
	assert_eq!(min.deltas.into_iter().collect::<Vec<_>>(), vec![(int(1), 2), (int(2), 1), (int(3), 1)]);
}

#[test]
fn removing_the_current_value_marks_it_lost_and_removing_another_does_not() {
	// Without the lost flag a removed minimum stays published after its last copy is gone.
	let mut min = KeyedExtremum::default();
	for v in [5, 2, 9] {
		min.add(Extreme::Min, &int(v));
	}
	min.remove(&int(9));
	assert!(!min.lost, "removing a non-extremum value must not force a rescan");
	min.remove(&int(2));
	assert!(min.lost, "removing the extremum must force a rescan");
	assert_eq!(min.deltas.get(&int(2)), Some(&0));
	assert_eq!(min.deltas.get(&int(9)), Some(&0));
}

#[test]
fn an_add_that_beats_a_lost_extremum_clears_the_lost_flag() {
	// Every value left is at least the lost one, so a smaller arrival is the exact new minimum.
	let mut min = KeyedExtremum::default();
	for v in [4, 6] {
		min.add(Extreme::Min, &int(v));
	}
	min.remove(&int(4));
	min.add(Extreme::Min, &int(5));
	assert!(min.lost, "an arrival above the lost minimum cannot prove it is the new minimum");
	min.add(Extreme::Min, &int(3));
	assert!(!min.lost);
	assert_eq!(min.current, Some(int(3)));
}

#[test]
fn removing_the_last_value_empties_the_slot_without_a_rescan() {
	// An empty slot must finalize to none, never to the value it held last.
	let mut max = KeyedExtremum::default();
	max.add(Extreme::Max, &int(8));
	max.remove(&int(8));
	assert_eq!(max.n, 0);
	assert!(!max.lost);
	assert_eq!(max.current, None);
}

#[test]
fn settle_refreshes_a_lost_min_from_the_keyspace_and_keeps_duplicates_counted() {
	// The count row must survive one removal of a duplicate, or the second copy disappears from the min.
	let mut store = MemoryStateStore::default();
	let mut min = KeyedExtremum::default();
	for v in [3, 1, 1, 2] {
		min.add(Extreme::Min, &int(v));
	}
	settle(&mut min, &mut store, Extreme::Min);
	assert_eq!(rows(&mut store), 3);
	min.remove(&int(1));
	settle(&mut min, &mut store, Extreme::Min);
	assert_eq!(min.finalize(), int(1));
	min.remove(&int(1));
	settle(&mut min, &mut store, Extreme::Min);
	assert_eq!(min.finalize(), int(2));
	assert_eq!(rows(&mut store), 2);
}

#[test]
fn settle_refreshes_a_lost_max_through_the_descending_keycode() {
	// A max scanned in ascending key order would surface the smallest value instead.
	let mut store = MemoryStateStore::default();
	let mut max = KeyedExtremum::default();
	for v in [-4, 10, 7, -20] {
		max.add(Extreme::Max, &int(v));
	}
	settle(&mut max, &mut store, Extreme::Max);
	max.remove(&int(10));
	settle(&mut max, &mut store, Extreme::Max);
	assert_eq!(max.finalize(), int(7));
}

#[test]
fn settle_after_removing_every_value_leaves_no_rows() {
	// A zero count row left behind grows the keyspace forever and resurfaces on the next rescan.
	let mut store = MemoryStateStore::default();
	let mut min = KeyedExtremum::default();
	for v in [1, 2, 2] {
		min.add(Extreme::Min, &int(v));
	}
	settle(&mut min, &mut store, Extreme::Min);
	for v in [2, 1, 2] {
		min.remove(&int(v));
	}
	settle(&mut min, &mut store, Extreme::Min);
	assert_eq!(rows(&mut store), 0);
	assert_eq!(min.finalize(), Value::none());
}

#[test]
fn settle_refuses_a_count_that_would_fall_below_zero() {
	// A removal of a value the keyspace never held means the blob and keyspace diverged; it must not pass silently.
	let mut store = MemoryStateStore::default();
	let mut min = KeyedExtremum::default();
	min.add(Extreme::Min, &int(1));
	min.remove(&int(1));
	min.add(Extreme::Min, &int(1));
	min.remove(&int(1));
	min.n = 1;
	min.deltas.insert(int(5), -1);
	assert!(min.settle(&mut store, group(), 0, Extreme::Min, Some(&ValueType::Int64)).is_err());
}

#[test]
#[should_panic(expected = "lost and not yet settled")]
fn finalize_refuses_a_lost_extremum() {
	// Publishing before the rescan would emit a value whose last copy was just deleted.
	let mut min = KeyedExtremum::default();
	min.add(Extreme::Min, &int(1));
	min.add(Extreme::Min, &int(2));
	min.deltas.clear();
	min.remove(&int(1));
	min.deltas.clear();
	min.finalize();
}
