// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	slice::from_ref,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::decode, pod::EncodedPodRow},
};
use reifydb_core::{
	key::operator::state::{
		GroupStateKey, KeyspaceId,
		group::GroupId,
		group_key::{GroupStateRange, IntoGroupStateKey},
		mask::KeyspaceMask,
	},
	state::{
		batch::StateBatch,
		per_key,
		timer::{GroupSweep, StateStore},
	},
};
use reifydb_value::{
	error::ValueError,
	factory::time::millis,
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	factory::coord::event_coord_at_millis,
	operator::state::{forget_pass::Forgetter, seal::coord::Coord, tests::MockStore},
	window::{
		accumulator::{AccumulatorEvents, AccumulatorOp, invertible::entry_map::EntryMapAccumulator},
		coord::ByDateTime,
		engine::{
			EmitKind, KeyspaceFamily, WindowResult, WindowStateKey,
			config::{TumblingCarryConfig, WindowEngineConfig},
			tumbling::{
				TumblingBuckets, TumblingEngine, WindowSlot,
				stage::carry::{Carry, CarryFold, CarrySlot},
			},
			tumbling_carry::TumblingCarryEngine,
		},
		span::WindowSpan,
	},
};

const WINDOW: u64 = 60;
const BTC: u32 = 1;
const ETH: u32 = 2;
const ADD: AccumulatorOp = AccumulatorOp::Add;
const DEL: AccumulatorOp = AccumulatorOp::Remove;

type Acc = EntryMapAccumulator<u64, f64>;
type Out = (f64, Option<f64>);
type Slot = WindowSlot<Acc, CarrySlot<f64, Out>>;
type Staged = TumblingEngine<u32, ByDateTime, Acc, Carry<f64, Out>>;
type Old = TumblingCarryEngine<u32, ByDateTime, Acc, f64, Out>;
type Buckets = TumblingBuckets<u32, ByDateTime, Vec<(u64, f64)>>;
type Arrival = Vec<(u32, WindowSpan<ByDateTime>)>;
type Emitted = (u64, u32, u64, Out, Option<Out>, EmitKind, Option<DateTime>);
type Event = (AccumulatorOp, u32, u64, u64, f64);

#[derive(Default)]
struct Counted {
	inner: MockStore,
	gets: Vec<Vec<GroupStateKey>>,
	sets: Vec<GroupStateKey>,
	removes: Vec<GroupStateKey>,
}

impl Counted {
	fn reset(&mut self) {
		self.gets.clear();
		self.sets.clear();
		self.removes.clear();
	}

	fn windows(keys: &[GroupStateKey]) -> BTreeSet<u64> {
		keys.iter()
			.filter(|key| key.keyspace() == Some(KeyspaceId::ACCUMULATOR))
			.filter_map(|key| key.group().and_then(|group| group.window_id()))
			.map(window_of)
			.collect()
	}

	fn window_reads(&self) -> Vec<BTreeSet<u64>> {
		self.gets.iter().map(|keys| Self::windows(keys)).filter(|windows| !windows.is_empty()).collect()
	}

	fn windows_written(&self) -> BTreeSet<u64> {
		Self::windows(&self.sets)
	}
}

impl StateStore for Counted {
	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.gets.push(keys.to_vec());
		self.inner.state_get(keys)
	}

	fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
		self.sets.extend(rows.iter().map(|(key, _)| key.clone()));
		self.inner.state_set(rows)
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
		self.removes.extend(keys.iter().cloned());
		self.inner.state_remove(keys)
	}

	fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
		per_key::read_batch(self, keys)
	}

	fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
		per_key::write_batch(self, batch)
	}

	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.inner.state_page_inner(range, limit)
	}

	fn group_sweep(
		&mut self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<GroupSweep, ValueError> {
		self.inner.group_sweep(groups, limit, keyspaces)
	}

	fn get_or_create_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.inner.get_or_create_row_numbers(group, keys)
	}

	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		self.inner.get_or_create_row_numbers_for_groups(groups)
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.inner.get_row_numbers(group, keys)
	}

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		self.inner.remove_row_number(group, keys)
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		self.inner.remove_row_number_for_group(groups)
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		self.inner.mint_row_numbers(count)
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		self.inner.get_row_numbers_for_groups(groups)
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		self.inner.set_row_numbers_for_groups(rows)
	}

	fn batch_time(&self) -> DateTime {
		self.inner.batch_time()
	}
}

fn window_at(window: u64) -> ByDateTime {
	event_coord_at_millis(i64::try_from(window * WINDOW).expect("a test window offset fits in i64 milliseconds"))
}

fn order(window: u64) -> u64 {
	window_at(window).to_order()
}

fn window_of(start: u64) -> u64 {
	(start - order(0)) / (order(1) - order(0))
}

fn slot(group: &u32, start: ByDateTime) -> (GroupId, EncodedKey) {
	(GroupId::window(Hash128(u128::from(*group)), start.to_order()), EncodedKey::new(Vec::new()))
}

fn row_key(group: &u32, start: ByDateTime) -> EncodedKey {
	EncodedKey::builder().u32(*group).u64(start.to_order()).build()
}

fn build(_group: &u32, _span: WindowSpan<ByDateTime>, value: &BTreeMap<u64, f64>, prev: Option<&f64>) -> Option<Out> {
	let sum: f64 = value.values().sum();
	(sum != 0.0).then(|| (sum, prev.copied()))
}

fn forward(value: &BTreeMap<u64, f64>, _prev: Option<&f64>) -> Option<f64> {
	value.last_key_value().map(|(_, close)| *close).filter(|close| *close >= 0.0)
}

fn route(events: &[Event]) -> (Buckets, Arrival) {
	let mut buckets: Buckets = BTreeMap::new();
	let mut arrival: Arrival = Vec::new();
	for (op, group, window, entry, price) in events {
		let span = WindowSpan::for_coord(window_at(*window), millis(WINDOW));
		if !buckets.contains_key(&(*group, span)) {
			arrival.push((*group, span));
		}
		buckets.entry((*group, span)).or_insert_with(AccumulatorEvents::new).push(*op, (*entry, *price));
	}
	(buckets, arrival)
}

fn emitted(results: Vec<WindowResult<u32, ByDateTime, Out>>) -> Vec<Emitted> {
	results.into_iter()
		.map(|result| {
			(
				result.row_number.0,
				result.group,
				window_of(result.span.start.to_order()),
				result.value,
				result.prior,
				result.kind,
				result.first_time,
			)
		})
		.collect()
}

fn staged() -> Staged {
	TumblingEngine::staged(WindowEngineConfig::builder().build())
}

fn fold(engine: &mut Staged, store: &mut Counted, events: &[Event]) -> Vec<Emitted> {
	let (buckets, arrival) = route(events);
	let results = engine
		.apply_with(store, buckets, &arrival, slot, &CarryFold::new(Acc::default, build, forward))
		.expect("the carry stage folds the batch");
	let opened: Vec<(u64, GroupId)> = engine
		.opened()
		.iter()
		.map(|(group, span)| (span.start.to_order(), slot(group, span.start).0))
		.collect();
	engine.index_opened(store, &opened).expect("the opened windows are indexed");
	emitted(results)
}

fn seal(engine: &mut Staged, store: &mut Counted, first_admitted: u64) {
	let sealed =
		engine.seal_due_within(store, order(first_admitted) - 1, usize::MAX).expect("the due windows seal");
	for group in sealed {
		let swept =
			store.group_sweep(&[group], usize::MAX, KeyspaceMask::data()).expect("the sweep reads").rows;
		engine.forget(store, &swept).expect("a sealed carry slot is forgotten");
	}
}

fn old() -> Old {
	TumblingCarryEngine::new(
		TumblingCarryConfig::builder(WindowEngineConfig::builder().build()).seals(true).build(),
	)
}

fn old_fold(engine: &mut Old, store: &mut MockStore, events: &[Event]) -> Vec<Emitted> {
	let (buckets, arrival) = route(events);
	emitted(engine
		.apply(store, buckets, &arrival, row_key, Acc::default, build, forward)
		.expect("the old carry engine folds the batch"))
}

fn stored(store: &mut Counted, group: u32, window: u64) -> Option<Slot> {
	let (id, key) = slot(&group, window_at(window));
	let key = (&WindowStateKey::new(KeyspaceFamily::Host, id, key)).into_group_state_key();
	store.inner
		.state_get(from_ref(&key))
		.expect("the store reads")
		.pop()
		.flatten()
		.map(|row| decode::<Slot>(&row).expect("a carry slot decodes"))
}

fn three_closes(engine: &mut Staged, store: &mut Counted, windows: [u64; 3]) -> Vec<u64> {
	let mut rows = Vec::new();
	for (window, price) in windows.into_iter().zip([10.0, 20.0, 30.0]) {
		rows.push(fold(engine, store, &[(ADD, BTC, window, 1, price)])[0].0);
	}
	store.reset();
	rows
}

#[test]
fn the_carry_stage_on_the_plain_home_emits_what_the_old_carry_engine_emits() {
	// Without this the stage may emit a row, row number, first time or carry the old carry engine does not.
	let steps: [(&str, &[Event]); 20] = [
		("open", &[(ADD, BTC, 0, 1, 10.0)]),
		("update", &[(ADD, BTC, 0, 2, 11.0)]),
		("rollover of two pairs against group order", &[(ADD, ETH, 1, 1, 50.0), (ADD, BTC, 1, 1, 12.0)]),
		(
			"three new windows out of order",
			&[(ADD, BTC, 4, 1, 15.0), (ADD, BTC, 2, 1, 13.0), (ADD, BTC, 3, 1, 14.0)],
		),
		("late row into an older window", &[(ADD, BTC, 1, 2, 12.5)]),
		("a gap", &[(ADD, BTC, 7, 1, 17.0), (ADD, ETH, 3, 1, 52.0)]),
		("late row that opens a window in the gap", &[(ADD, BTC, 5, 1, 16.0)]),
		("late row that opens a window older than the oldest", &[(ADD, ETH, 0, 1, 49.0)]),
		("retraction of a window that never opened", &[(DEL, BTC, 9, 1, 1.0)]),
		("remove", &[(DEL, BTC, 3, 1, 14.0)]),
		("retraction of an emptied window", &[(DEL, BTC, 3, 1, 14.0)]),
		("late row before an emptied window", &[(ADD, BTC, 2, 2, 13.2)]),
		("update after an emptied window", &[(ADD, BTC, 4, 2, 15.5)]),
		("reopen", &[(ADD, BTC, 3, 1, 14.5)]),
		("a close that carries nothing forward", &[(ADD, BTC, 2, 3, -1.0)]),
		("update after a stored none carry", &[(ADD, BTC, 3, 2, 14.6)]),
		("update of the oldest unsealed window", &[(ADD, BTC, 2, 4, 13.5)]),
		("new windows after a seal", &[(ADD, BTC, 8, 1, 18.0), (ADD, ETH, 4, 1, 51.0)]),
		("an output built as none", &[(ADD, BTC, 8, 2, -18.0)]),
		("an output built again", &[(ADD, BTC, 8, 3, 1.0)]),
	];
	let expected_rows: [usize; 20] = [1, 1, 2, 3, 4, 2, 2, 3, 0, 4, 0, 4, 3, 4, 5, 4, 5, 2, 1, 1];
	let mut engine = staged();
	let mut store = Counted::default();
	let mut reference = old();
	let mut reference_store = MockStore::default();
	for (index, ((step, events), rows)) in steps.into_iter().zip(expected_rows).enumerate() {
		if step == "update of the oldest unsealed window" {
			seal(&mut engine, &mut store, 2);
			reference.seal_due(&mut reference_store, window_at(2), row_key).expect("the old engine seals");
			assert!(stored(&mut store, BTC, 1).is_none(), "a sealed older carry window must leave no row");
		}
		let new = fold(&mut engine, &mut store, events);
		let old = old_fold(&mut reference, &mut reference_store, events);
		assert_eq!(new, old, "step {index} ({step}): the stage and the old engine emit different rows");
		assert_eq!(
			new.len(),
			rows,
			"step {index} ({step}): the row count moved, so the step tests another case"
		);
	}
}

#[test]
fn a_stored_carry_in_is_the_stored_carry_out_of_the_window_before_it() {
	// Without this a window stores the walk's running carry, which the window before it never stored.
	let mut engine = staged();
	let mut store = Counted::default();
	let first = fold(&mut engine, &mut store, &[(ADD, BTC, 0, 1, 10.0)]);
	assert_eq!(first[0].3, (10.0, None), "the first window has nothing to carry in");
	let second = fold(&mut engine, &mut store, &[(ADD, BTC, 1, 1, 20.0)]);
	assert_eq!(second[0].3, (20.0, Some(10.0)), "the second window carries in the first window's close");

	let rotated = fold(
		&mut engine,
		&mut store,
		&[(ADD, BTC, 2, 1, -5.0), (ADD, BTC, 3, 1, 30.0), (ADD, BTC, 4, 1, 40.0)],
	);
	let values: Vec<Out> = rotated.iter().map(|row| row.3).collect();
	assert_eq!(
		values,
		vec![(-5.0, Some(20.0)), (30.0, Some(20.0)), (40.0, Some(30.0))],
		"three windows of one batch must rotate the carry, keeping the older carry past a none"
	);

	let slots: Vec<Slot> = (0..5).map(|window| stored(&mut store, BTC, window).expect("the window row")).collect();
	assert_eq!(slots[0].extra.carry_in, None);
	assert_eq!(slots[2].extra.carry_out, None, "a close that carries nothing forward stores none");
	for window in 1..5 {
		assert_eq!(
			slots[window].extra.carry_in,
			slots[window - 1].extra.carry_out,
			"window {window} stores a carry in that is not the stored carry out before it"
		);
	}
}

#[test]
fn a_late_row_updates_every_later_window_with_its_stored_prior_and_rewrites_only_changed_rows() {
	// Without this a late row emits a rebuilt prior no sink holds, or rewrites rows whose carry did not move.
	let mut engine = staged();
	let mut store = Counted::default();
	let rows = three_closes(&mut engine, &mut store, [0, 1, 2]);

	let late = fold(&mut engine, &mut store, &[(ADD, BTC, 0, 2, 11.0)]);
	let time = |window: u64| window_at(window).0;
	assert_eq!(
		late,
		vec![
			(rows[0], BTC, 0, (21.0, None), Some((10.0, None)), EmitKind::Update, Some(time(0))),
			(
				rows[1],
				BTC,
				1,
				(20.0, Some(11.0)),
				Some((20.0, Some(10.0))),
				EmitKind::Update,
				Some(time(1))
			),
			(
				rows[2],
				BTC,
				2,
				(30.0, Some(20.0)),
				Some((30.0, Some(20.0))),
				EmitKind::Update,
				Some(time(2))
			),
		],
		"every later window must update with the output it stored last as its prior"
	);
	assert_eq!(
		store.window_reads(),
		vec![BTreeSet::from([0, 1, 2])],
		"the late window and every later window must be read in one slot batch"
	);
	assert_eq!(
		store.windows_written(),
		BTreeSet::from([0, 1]),
		"only the rows whose carry or output changed may be rewritten"
	);
}

#[test]
fn a_batch_that_changes_nothing_emits_nothing_and_writes_nothing() {
	// Without this a retraction that matches no row opens a window, writes its slot and indexes a seal.
	let mut engine = staged();
	let mut store = Counted::default();
	fold(&mut engine, &mut store, &[(ADD, BTC, 0, 1, 10.0)]);
	store.reset();

	let missing = fold(&mut engine, &mut store, &[(DEL, BTC, 1, 1, 5.0)]);
	assert!(missing.is_empty(), "a retraction of a window that never opened must emit nothing");
	assert!(engine.opened().is_empty(), "a window nothing changed must not be opened");
	assert!(stored(&mut store, BTC, 1).is_none(), "a window nothing changed must leave no row");

	let removed = fold(&mut engine, &mut store, &[(DEL, BTC, 0, 1, 10.0)]);
	assert_eq!(removed.len(), 1, "precondition: the window empties and withdraws its row");
	store.reset();
	let emptied = fold(&mut engine, &mut store, &[(DEL, BTC, 0, 1, 10.0)]);
	assert!(emptied.is_empty(), "a retraction of an emptied window must emit nothing");
	assert!(store.sets.is_empty() && store.removes.is_empty(), "a batch that changes nothing must write nothing");
}

#[test]
fn an_emptied_window_removes_its_row_keeps_its_slot_and_passes_the_carry_through() {
	// Without this an emptied window cuts the chain, and the window after it loses the carry of the window before.
	let mut engine = staged();
	let mut store = Counted::default();
	let rows = three_closes(&mut engine, &mut store, [0, 1, 2]);

	let emptied = fold(&mut engine, &mut store, &[(DEL, BTC, 1, 1, 20.0)]);
	let time = |window: u64| window_at(window).0;
	assert_eq!(
		emptied,
		vec![
			(rows[1], BTC, 1, (20.0, Some(10.0)), None, EmitKind::Remove, Some(time(1))),
			(
				rows[2],
				BTC,
				2,
				(30.0, Some(10.0)),
				Some((30.0, Some(20.0))),
				EmitKind::Update,
				Some(time(2))
			),
		],
		"the emptied window withdraws its row and the next window carries in the close before it"
	);
	let slot = stored(&mut store, BTC, 1).expect("an emptied carry window keeps its slot until seal");
	assert_eq!(slot.row, None, "a withdrawn window owns no row");
	assert!(slot.extra.last_output.is_none(), "a withdrawn window stores no last output");
	assert_eq!(slot.extra.carry_out, Some(10.0), "an emptied window stores the carry it passes through");

	let after = fold(&mut engine, &mut store, &[(ADD, BTC, 2, 2, 31.0)]);
	assert_eq!(after[0].3, (61.0, Some(10.0)), "a later batch must still read the passed carry");

	let reopened = fold(&mut engine, &mut store, &[(ADD, BTC, 1, 1, 21.0)]);
	assert_eq!(reopened[0].5, EmitKind::Insert, "a reopened window publishes a new row");
	assert_ne!(reopened[0].0, rows[1], "a reopened window must not reuse the row it withdrew");
}

#[test]
fn a_late_row_that_opens_an_older_window_takes_the_next_windows_carry_in_and_reads_no_row_before_it() {
	// Without this a late opened window reads the row before it on every such trade, or starts with no carry.
	let mut engine = staged();
	let mut store = Counted::default();
	three_closes(&mut engine, &mut store, [0, 3, 4]);

	let between = fold(&mut engine, &mut store, &[(ADD, BTC, 2, 1, 15.0)]);
	assert_eq!(between[0].3, (15.0, Some(10.0)), "the opened window carries in what the next window carried in");
	assert_eq!(between[0].5, EmitKind::Insert);
	assert_eq!(
		store.window_reads(),
		vec![BTreeSet::from([2, 3, 4])],
		"the window before a late opened window must not be read"
	);

	seal(&mut engine, &mut store, 1);
	store.reset();
	let oldest = fold(&mut engine, &mut store, &[(ADD, BTC, 1, 1, 12.0)]);
	assert_eq!(
		oldest[0].3,
		(12.0, Some(10.0)),
		"a window opened below the oldest listed one carries in that window's old carry in"
	);
	assert_eq!(oldest[1].3, (15.0, Some(12.0)), "the window after it now carries in the late close");
	assert_eq!(store.window_reads(), vec![BTreeSet::from([1, 2, 3, 4])]);
}
