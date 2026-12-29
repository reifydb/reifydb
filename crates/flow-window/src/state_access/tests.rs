// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_macro::operator_state;
use reifydb_model::{
	key::operator::state::{
		GroupStateKey, KeyspaceId, group::GroupId, group_key::GroupStateRange, mask::KeyspaceMask,
		range::unmanaged_key,
	},
	state::{
		batch::StateBatch,
		operator_queue::{OperatorQueueAccess, OperatorQueueEntry},
		timer::{GroupSweep, TimerKind, TimerStore},
	},
};
use reifydb_testing_core::per_key;
use reifydb_value::value::{datetime::DateTime, row_number::RowNumber};

use super::*;
use crate::state::tests::inner_bytes;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct Key(String);

impl Key {
	fn new(key: impl Into<String>) -> Self {
		Self(key.into())
	}
}

impl HeapSize for Key {
	fn heap_size(&self) -> usize {
		self.0.capacity()
	}
}

impl IntoGroupStateKey for &Key {
	fn into_group_state_key(self) -> GroupStateKey {
		unmanaged_key(self.0.as_bytes()).expect("a custom state key must be at most sixteen bytes").into()
	}
}

#[operator_state]
#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct Cell {
	value: i32,
}

impl HeapSize for Cell {
	fn heap_size(&self) -> usize {
		0
	}
}

fn cell(value: i32) -> Cell {
	Cell {
		value,
	}
}

#[derive(Default)]
struct MockStore {
	data: HashMap<Vec<u8>, EncodedPodRow>,
	removes: usize,
	sets: usize,
	gets: usize,
	classifications: Vec<(Vec<u8>, bool)>,

	batch_time: DateTime,
}

impl TimerStore for MockStore {
	fn arm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
		unreachable!("the window engine never arms timers; only the shell above it does")
	}

	fn disarm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
		unreachable!("the window engine never disarms timers; only the shell above it does")
	}

	fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
		Ok(None)
	}
}

impl OperatorQueueAccess for MockStore {
	fn operator_queue_push(
		&mut self,
		_queue: KeyspaceId,
		_rows: Vec<OperatorQueueEntry>,
	) -> Result<(), ValueError> {
		unreachable!("the mock store holds no queue")
	}

	fn operator_queue_pop(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
		_through: &[u8],
		_limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		unreachable!("the mock store holds no queue")
	}

	fn operator_queue_first(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
	) -> Result<Option<OperatorQueueEntry>, ValueError> {
		unreachable!("the mock store holds no queue")
	}

	fn operator_queue_peek(
		&mut self,
		_queue: KeyspaceId,
		_from: Bound<&[u8]>,
		_limit: usize,
	) -> Result<Vec<OperatorQueueEntry>, ValueError> {
		unreachable!("the mock store holds no queue")
	}

	fn operator_queue_remove(&mut self, _queue: KeyspaceId, _keys: &[EncodedKey]) -> Result<(), ValueError> {
		unreachable!("the mock store holds no queue")
	}
}

impl StateStore for MockStore {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.gets += 1;
		Ok(keys.iter().map(|key| self.data.get(key.as_slice()).cloned()).collect())
	}

	fn state_classify(&mut self, key: &GroupStateKey, exists: bool) {
		self.classifications.push((key.as_slice().to_vec(), exists));
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		let range = inner_bytes(range);
		let after_start = |k: &[u8]| match &range.start {
			Bound::Included(s) => k >= s.as_bytes(),
			Bound::Excluded(s) => k > s.as_bytes(),
			Bound::Unbounded => true,
		};
		let before_end = |k: &[u8]| match &range.end {
			Bound::Included(e) => k <= e.as_bytes(),
			Bound::Excluded(e) => k < e.as_bytes(),
			Bound::Unbounded => true,
		};
		let mut matched: Vec<(Vec<u8>, EncodedPodRow)> = self
			.data
			.iter()
			.filter(|(k, _)| after_start(k) && before_end(k))
			.map(|(k, v)| (k.clone(), v.clone()))
			.collect();
		matched.sort_by(|a, b| a.0.cmp(&b.0));
		if let Some(limit) = limit {
			matched.truncate(limit);
		}
		Ok(matched
			.into_iter()
			.map(|(k, b)| {
				let k = GroupStateKey::from_framed(EncodedKey::new(k))
					.expect("fake store holds an unframed state key");
				(k, b)
			})
			.collect())
	}

	fn get_or_create_row_numbers(
		&mut self,
		_group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(keys.iter().enumerate().map(|(i, _)| (RowNumber(i as u64 + 1), true)).collect())
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(groups.iter().enumerate().map(|(i, _)| (RowNumber(i as u64 + 1), true)).collect())
	}

	fn mint_row_numbers(&mut self, _count: usize) -> Result<RowNumber, ValueError> {
		Ok(RowNumber(1))
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(vec![None; groups.len()])
	}

	fn set_row_numbers_for_groups(&mut self, _rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		Ok(())
	}

	fn get_row_numbers(
		&mut self,
		_group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(keys.iter().enumerate().map(|(i, _)| Some(RowNumber(i as u64 + 1))).collect())
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.removes += 1;
		for key in keys {
			self.data.remove(key.as_slice());
		}
		Ok(())
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		per_key::read_batch(self, keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		per_key::write_batch(self, batch)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		self.sets += 1;
		for (key, payload) in rows {
			self.data.insert(key.as_slice().to_vec(), payload);
		}
		Ok(())
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		per_key::group_sweep(self, groups, limit, keyspaces)
	}

	fn remove_row_number(&mut self, _group: GroupId, _keys: &[EncodedKey]) -> Result<(), ValueError> {
		Ok(())
	}

	fn remove_row_number_for_group(&mut self, _groups: &[GroupId]) -> Result<(), ValueError> {
		Ok(())
	}

	fn batch_time(&self) -> DateTime {
		self.batch_time
	}
}

#[test]
fn set_reaches_the_store_without_waiting_for_flush() {
	let mut store = MockStore::default();

	set(&mut store, vec![(Key::new("a"), cell(7))]).unwrap();

	assert_eq!(store.sets, 1, "set must issue exactly one state_set");
	assert!(!store.data.is_empty(), "the value must be in the store before any flush");
	assert_eq!(get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0), Some(cell(7)));
}

#[test]
fn get_reads_through_to_the_store_every_time() {
	let mut store = MockStore::default();
	set(&mut store, vec![(Key::new("a"), cell(1))]).unwrap();

	get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0);
	get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0);

	assert_eq!(store.gets, 2, "each get must be served by the store, never from residency");
}

#[test]
fn a_miss_consults_the_store_rather_than_proving_absence() {
	let mut store = MockStore::default();

	assert_eq!(get::<_, Cell>(&mut store, from_ref(&Key::new("absent"))).unwrap().remove(0), None);
	assert_eq!(store.gets, 1, "the miss must have consulted the store");
}

#[test]
fn a_read_leaves_the_row_in_the_store_for_the_next_reader() {
	let mut store = MockStore::default();
	set(&mut store, vec![(Key::new("a"), cell(3))]).unwrap();

	assert_eq!(get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0), Some(cell(3)));
	assert_eq!(store.removes, 0, "a read must not issue a state_remove");
	assert_eq!(get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0), Some(cell(3)));
}

#[test]
fn read_then_persist_round_trips_a_mutation() {
	let mut store = MockStore::default();
	set(&mut store, vec![(Key::new("a"), cell(1))]).unwrap();

	let mut value = get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0).unwrap();
	value.value += 41;
	set(&mut store, vec![(Key::new("a"), value)]).unwrap();

	assert_eq!(get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0), Some(cell(42)));
}

#[test]
fn remove_issues_a_state_remove_and_the_key_reads_back_absent() {
	let mut store = MockStore::default();
	set(&mut store, vec![(Key::new("a"), cell(5))]).unwrap();

	remove(&mut store, from_ref(&Key::new("a"))).unwrap();

	assert_eq!(store.removes, 1);
	assert_eq!(get::<_, Cell>(&mut store, from_ref(&Key::new("a"))).unwrap().remove(0), None);
}

#[test]
fn a_typed_session_hands_the_write_the_presence_it_already_read() {
	let mut store = MockStore::default();
	set(&mut store, vec![(Key::new("a"), cell(123_456_789))]).unwrap();
	store.classifications.clear();

	let mut session = batch::<_, Cell>(&mut store, &[Key::new("a")]).unwrap();
	session.set(0, &cell(1)).unwrap();
	session.commit(&mut store).unwrap();

	assert_eq!(store.gets, 1, "the session must read its keys in exactly one batch read");
	assert_eq!(
		store.classifications.len(),
		1,
		"the write must be handed exactly one pre-image, or it falls back to reading the key again"
	);
	assert!(store.classifications[0].1, "a key the read found must be handed down as present");
}

#[test]
fn a_typed_session_over_an_absent_key_hands_down_an_absence() {
	let mut store = MockStore::default();

	let mut session = batch::<_, Cell>(&mut store, &[Key::new("missing")]).unwrap();
	session.set(0, &cell(3)).unwrap();
	session.commit(&mut store).unwrap();

	assert_eq!(
		store.classifications,
		vec![(Key::new("missing").into_group_state_key().as_slice().to_vec(), false)],
		"a key the read did not find must be handed down as absent, not left for the write to discover"
	);
}

#[test]
fn a_typed_multi_get_hands_the_write_the_presence_it_already_read() {
	let mut store = MockStore::default();
	set(&mut store, vec![(Key::new("a"), cell(123_456_789))]).unwrap();
	store.classifications.clear();

	let values = get_classified::<_, Cell>(&mut store, &[Key::new("a")]).unwrap();

	assert_eq!(values, vec![Some(cell(123_456_789))], "classifying must not disturb the value it returns");
	assert_eq!(store.gets, 1, "the multi-get must read its keys in exactly one batch read");
	assert!(store.classifications[0].1, "a key the read found must be handed down as present");
}

#[test]
fn a_typed_multi_get_of_a_key_that_is_not_there_hands_down_an_absence() {
	let mut store = MockStore::default();

	get_classified::<_, Cell>(&mut store, &[Key::new("missing")]).unwrap();

	assert_eq!(
		store.classifications,
		vec![(Key::new("missing").into_group_state_key().as_slice().to_vec(), false)],
		"a key the read did not find must be handed down as absent, not left for the write to discover"
	);
}
