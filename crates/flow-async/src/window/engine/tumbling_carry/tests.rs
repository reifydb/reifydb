// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::row::{operator::state::decode, pod::EncodedPodRow};
use reifydb_core::{
	key::operator::{
		keyspace::due::FORGOTTEN_AT_FLUSH,
		state::{GroupStateKey, KeyspaceId, OperatorStateKey, group_key::GroupStateRange, mask::KeyspaceMask},
	},
	state::{
		batch::StateBatch,
		per_key,
		timer::{GroupSweep, TimerKind, TimerStore},
	},
};
use reifydb_value::{
	factory::time::{at_millis, millis},
	value::{datetime::DateTime, duration::Duration, row_number::RowNumber},
};

use super::*;
use crate::{
	factory::coord::event_coord_at_millis,
	operator::state::{seal::coord::Coord, tests::inner_bytes},
	window::{
		accumulator::{AccumulatorOp, invertible::entry_map::EntryMapAccumulator, tests::events},
		coord::ByDateTime,
		engine::{EmitKind, WindowResult, config::WindowEngineConfig, tumbling::TumblingBuckets},
	},
};

const WINDOW: u64 = 60;
const KNOWN_PAIRS: u64 = 3_000;

#[derive(Default)]
struct CountingStore {
	data: HashMap<Vec<u8>, EncodedPodRow>,
	rows: HashMap<(GroupId, Vec<u8>), RowNumber>,
	next_row: u64,
	forgets: bool,
	meta_rows_read: usize,
	range_reads: usize,
}

impl CountingStore {
	fn keyspace_count(&self, keyspace: KeyspaceId) -> usize {
		self.data
			.keys()
			.filter(|k| OperatorStateKey::decode_inner(k).is_some_and(|(_, found, _)| found == keyspace))
			.count()
	}

	fn accumulator_count(&self) -> usize {
		self.keyspace_count(KeyspaceId::ACCUMULATOR)
	}

	fn meta_entry_count(&self) -> usize {
		self.keyspace_count(KeyspaceId::WINDOW_META)
	}

	fn is_meta(key: &[u8]) -> bool {
		OperatorStateKey::decode_inner(key).is_some_and(|(_, found, _)| found == KeyspaceId::WINDOW_META)
	}

	fn row_mapping_count(&self) -> usize {
		self.rows.len()
	}

	fn drop_group_data_entries(&mut self) -> usize {
		let keys: Vec<Vec<u8>> = self
			.data
			.keys()
			.filter(|k| {
				OperatorStateKey::decode_inner(k)
					.is_some_and(|(group, found, _)| !group.is_root() && found.is_data())
			})
			.cloned()
			.collect();
		for key in &keys {
			self.data.remove(key);
		}
		keys.len()
	}
}

impl TimerStore for CountingStore {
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

impl CountingStore {
	fn row_number_for(&mut self, group: GroupId, key: &EncodedKey) -> (RowNumber, bool) {
		let slot_key = (group, key.as_bytes().to_vec());
		if let Some(rn) = self.rows.get(&slot_key) {
			return (*rn, false);
		}
		self.next_row += 1;
		let rn = RowNumber(self.next_row);
		self.rows.insert(slot_key, rn);
		(rn, true)
	}
}

impl StateStore for CountingStore {
	fn state_forgets_groups(&self) -> bool {
		self.forgets
	}

	fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
		self.meta_rows_read += keys
			.iter()
			.filter(|key| Self::is_meta(key.as_slice()) && self.data.contains_key(key.as_slice()))
			.count();
		Ok(keys.iter().map(|key| self.data.get(key.as_slice()).cloned()).collect())
	}
	fn state_page_inner(
		&mut self,
		range: GroupStateRange,
		limit: Option<usize>,
	) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
		self.range_reads += 1;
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
		self.meta_rows_read += matched.iter().filter(|(k, _)| Self::is_meta(k)).count();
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
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(keys.iter().map(|key| self.row_number_for(group, key)).collect())
	}
	fn get_or_create_row_numbers_for_groups(
		&mut self,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		Ok(groups.iter().map(|group| self.row_number_for(*group, &EncodedKey::new(Vec::new()))).collect())
	}

	fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
		let first = self.next_row + 1;
		self.next_row += count as u64;
		Ok(RowNumber(first))
	}

	fn get_row_numbers_for_groups(&mut self, groups: &[GroupId]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(groups.iter().map(|group| self.rows.get(&(*group, Vec::new())).copied()).collect())
	}

	fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
		for (group, row) in rows {
			self.rows.insert((*group, Vec::new()), *row);
		}
		Ok(())
	}

	fn get_row_numbers(
		&mut self,
		group: GroupId,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<RowNumber>>, ValueError> {
		Ok(keys.iter().map(|key| self.rows.get(&(group, key.as_bytes().to_vec())).copied()).collect())
	}

	fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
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

	fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
		for key in keys {
			self.rows.remove(&(group, key.as_bytes().to_vec()));
		}
		Ok(())
	}

	fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
		for group in groups {
			self.rows.remove(&(*group, Vec::new()));
		}
		Ok(())
	}

	fn batch_time(&self) -> DateTime {
		DateTime::EPOCH
	}
}

type Engine = TumblingCarryEngine<String, ByDateTime, EntryMapAccumulator<u64, f64>, f64, f64>;

fn window_at(millis: u64) -> ByDateTime {
	event_coord_at_millis(i64::try_from(millis).expect("test window offset fits in i64 milliseconds"))
}

fn order(millis: u64) -> u64 {
	window_at(millis).to_order()
}

fn carry_config(immutable: Option<Duration>) -> TumblingCarryConfig<ByDateTime> {
	TumblingCarryConfig::builder(WindowEngineConfig::builder().build())
		.immutable(immutable)
		.seals(immutable.is_none())
		.build()
}

fn idle_config(idle_forget: Duration) -> TumblingCarryConfig<ByDateTime> {
	TumblingCarryConfig::builder(WindowEngineConfig::builder().build())
		.idle_forget(Some(idle_forget))
		.seals(true)
		.build()
}

fn feed(engine: &mut Engine, store: &mut CountingStore, ws: ByDateTime, price: f64) {
	let _ = feed_group(engine, store, "BTC", ws, price);
}

fn feed_group(
	engine: &mut Engine,
	store: &mut CountingStore,
	group: &str,
	ws: ByDateTime,
	price: f64,
) -> Vec<WindowResult<String, ByDateTime, f64>> {
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	let span = WindowSpan::for_coord(ws, millis(WINDOW));
	buckets.insert((group.to_string(), span), events([(AccumulatorOp::Add, (ws.to_order(), price))]));
	let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
	engine.apply(
		store,
		buckets,
		&order,
		|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
		EntryMapAccumulator::<u64, f64>::default,
		|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
			(!v.is_empty()).then(|| v.values().sum::<f64>())
		},
		|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
	)
	.expect("apply")
}

#[test]
fn immutable_folds_old_windows_and_forgets_accumulator_rows() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(Some(millis(2 * WINDOW))));
	for i in 0..60u64 {
		feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
	}
	assert!(
		store.accumulator_count() <= 4,
		"folded windows must forget their accumulator rows; found {} live rows after 60 windows",
		store.accumulator_count()
	);
}

#[test]
fn immutable_folds_old_windows_and_forgets_row_number_mappings() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(Some(millis(2 * WINDOW))));
	for i in 0..60u64 {
		feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
	}
	assert!(
		store.row_mapping_count() <= 4,
		"folded windows must forget their row-number mappings; found {} live mappings after 60 windows",
		store.row_mapping_count()
	);
}

#[test]
fn a_window_whose_state_was_forgotten_updates_its_row_rather_than_inserting_a_second() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	let published = feed_group(&mut engine, &mut store, "BTC", event_coord_at_millis(0), 5.0);
	assert_eq!(published.len(), 1);
	assert!(matches!(published[0].kind, EmitKind::Insert), "precondition: the window publishes once");

	assert!(store.drop_group_data_entries() > 0, "precondition: the sweep must have erased something");
	assert_eq!(
		store.row_mapping_count(),
		0,
		"the row lives in the window entry, so the hot path writes no mapping"
	);

	let mut engine = Engine::new(carry_config(None));
	let republished = feed_group(&mut engine, &mut store, "BTC", event_coord_at_millis(0), 3.0);

	assert_eq!(republished.len(), 1);
	assert_eq!(
		republished[0].kind,
		EmitKind::Update,
		"the published row survived the sweep, so this is an update and not a second insert"
	);
	assert_eq!(republished[0].row_number, published[0].row_number, "the woken window keeps the row it published");
}

#[test]
fn every_successive_window_emits_its_own_result() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	let mut emitted_windows = Vec::new();
	for i in 0..5u64 {
		let out = feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64 + 1.0);
		println!(
			"[win-probe] fed window_start={} results={} kinds={:?}",
			i * WINDOW,
			out.len(),
			out.iter().map(|r| (r.span.start, r.kind)).collect::<Vec<_>>()
		);
		if !out.is_empty() {
			emitted_windows.push(i * WINDOW);
		}
	}
	assert_eq!(
		emitted_windows,
		vec![0, WINDOW, 2 * WINDOW, 3 * WINDOW, 4 * WINDOW],
		"each window that received an event must publish; a ladder that stops after the first \
		 window is the production stall"
	);
}

fn seal_key(group: &String, window: ByDateTime) -> EncodedKey {
	EncodedKey::builder().str(group).u64(window.to_order()).build()
}

fn feed_carrying(
	engine: &mut Engine,
	store: &mut CountingStore,
	window_start: ByDateTime,
	ts: u64,
	price: f64,
) -> Vec<WindowResult<String, ByDateTime, f64>> {
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	let span = WindowSpan::for_coord(window_start, millis(WINDOW));
	buckets.insert(("BTC".to_string(), span), events([(AccumulatorOp::Add, (ts, price))]));
	let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
	engine.apply(
		store,
		buckets,
		&order,
		seal_key,
		EntryMapAccumulator::<u64, f64>::default,
		|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, p: Option<&f64>| {
			Some(v.values().sum::<f64>() + p.copied().unwrap_or(1000.0))
		},
		|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
	)
	.expect("apply")
}

fn known_pairs_with_every_window_sealed() -> (Engine, CountingStore) {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for pair in 0..KNOWN_PAIRS {
		feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(0), 1.0);
	}
	engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();
	assert_eq!(store.accumulator_count(), 0, "precondition: every first window must be sealed");
	(engine, store)
}

#[test]
fn a_seal_reads_only_the_metas_of_pairs_with_a_window_to_seal() {
	let (mut engine, mut store) = known_pairs_with_every_window_sealed();
	for pair in 0..10u64 {
		feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(WINDOW), 2.0);
	}
	store.meta_rows_read = 0;

	engine.seal_due(&mut store, window_at(2 * WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 0, "the ten traded windows must be sealed");
	assert_eq!(store.meta_rows_read, 10, "ten pairs sealed a window among {KNOWN_PAIRS} known pairs");
}

#[test]
fn a_seal_with_no_window_below_the_watermark_reads_no_meta() {
	let (mut engine, mut store) = known_pairs_with_every_window_sealed();
	feed_group(&mut engine, &mut store, "P0", window_at(5 * WINDOW), 2.0);
	store.meta_rows_read = 0;

	engine.seal_due(&mut store, window_at(2 * WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 1, "the admitted window must stay open");
	assert_eq!(store.meta_rows_read, 0);
}

#[test]
fn a_pair_that_trades_again_after_all_its_windows_sealed_is_sealed_again() {
	let (mut engine, mut store) = known_pairs_with_every_window_sealed();
	feed_group(&mut engine, &mut store, "P7", window_at(3 * WINDOW), 2.0);
	assert_eq!(store.accumulator_count(), 1, "precondition: the returning pair must hold one open window");

	engine.seal_due(&mut store, window_at(4 * WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 0);
	assert_eq!(store.meta_entry_count() as u64, KNOWN_PAIRS, "a seal must keep every pair's carry");
}

#[test]
fn a_pair_lists_each_window_once_per_start_and_batch() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..3u64 {
		feed_group(&mut engine, &mut store, "P", window_at(i * WINDOW), 1.0);
	}
	feed_group(&mut engine, &mut store, "Q", window_at(0), 1.0);
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 4, "one row per start and batch");
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));

	engine.seal_due(&mut store, window_at(2 * WINDOW), seal_key).unwrap();

	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 1, "a seal must take every row below it");
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(2 * WINDOW)));

	feed_group(&mut engine, &mut store, "Q", window_at(3 * WINDOW), 1.0);
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 2, "a window opened after a seal must be listed");

	engine.seal_due(&mut store, window_at(10 * WINDOW), seal_key).unwrap();

	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
	assert_eq!(store.accumulator_count(), 0);
}

#[test]
fn a_seal_backlog_drains_in_one_call_and_leaves_nothing_due() {
	let mut store = CountingStore::default();
	let config = TumblingCarryConfig::builder(WindowEngineConfig::builder().build()).seals(true).build();
	let mut engine = Engine::new(config);
	for pair in 0..300u64 {
		feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(0), 1.0);
	}

	let mut open_after_each_call = Vec::new();
	for _ in 0..2 {
		engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();
		open_after_each_call.push((store.accumulator_count(), engine.earliest_seal(&mut store).unwrap()));
	}

	assert_eq!(open_after_each_call, vec![(0, None), (0, None)]);
}

#[test]
fn the_earliest_seal_is_answered_from_memory_until_the_oldest_due_row_moves() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	feed_group(&mut engine, &mut store, "Q", window_at(WINDOW), 1.0);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
	assert!(store.range_reads > 0, "precondition: the first answer must come from the store");

	feed_group(&mut engine, &mut store, "P", window_at(0), 2.0);
	feed_group(&mut engine, &mut store, "R", window_at(2 * WINDOW), 1.0);
	store.range_reads = 0;
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
	assert_eq!(store.range_reads, 0, "a later pair must not send the engine back to the store");

	engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

	assert_eq!(
		engine.earliest_seal(&mut store).unwrap(),
		Some(order(WINDOW)),
		"once the oldest row is sealed away the answer must move to the next pair"
	);
}

fn retract_group(engine: &mut Engine, store: &mut CountingStore, group: &str, ws: ByDateTime, price: f64) {
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	let span = WindowSpan::for_coord(ws, millis(WINDOW));
	buckets.insert((group.to_string(), span), events([(AccumulatorOp::Remove, (ws.to_order(), price))]));
	let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
	engine.apply(
		store,
		buckets,
		&order,
		|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
		EntryMapAccumulator::<u64, f64>::default,
		|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
			(!v.is_empty()).then(|| v.values().sum::<f64>())
		},
		|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
	)
	.expect("apply");
}

#[test]
fn a_late_row_that_opens_an_older_window_lists_it_and_lowers_the_earliest_seal() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	feed_group(&mut engine, &mut store, "P", window_at(2 * WINDOW), 1.0);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(2 * WINDOW)));

	feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);

	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 2, "each opened window must own a row");
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
	assert_eq!(
		Engine::new(carry_config(None)).earliest_seal(&mut store).unwrap(),
		Some(order(0)),
		"the stored row must agree with the engine's memory"
	);
}

#[test]
fn a_retraction_that_empties_the_oldest_window_keeps_it_listed_until_its_seal() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	feed_group(&mut engine, &mut store, "P", window_at(WINDOW), 2.0);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));

	retract_group(&mut engine, &mut store, "P", window_at(0), 1.0);

	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 2, "an emptied window must stay listed");
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
	assert_eq!(
		Engine::new(carry_config(None)).earliest_seal(&mut store).unwrap(),
		Some(order(0)),
		"the stored row must agree with the engine's memory"
	);
}

#[test]
fn a_retraction_that_empties_the_only_window_keeps_it_listed_until_its_seal() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));

	retract_group(&mut engine, &mut store, "P", window_at(0), 1.0);

	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 1);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
}

#[test]
fn an_engine_that_never_seals_lists_no_window() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(Some(millis(2 * WINDOW))));
	for i in 0..6u64 {
		feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
	}

	assert_eq!(store.accumulator_count(), 3, "precondition: windows 0 to 2 must be folded");
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0, "nothing reads the index here");
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
	assert_eq!(
		Engine::new(carry_config(None)).earliest_seal(&mut store).unwrap(),
		None,
		"the stored row must agree with the engine's memory"
	);
}

fn feed_pairs(engine: &mut Engine, store: &mut CountingStore, pairs: u64, ws: ByDateTime) {
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	let span = WindowSpan::for_coord(ws, millis(WINDOW));
	for pair in 0..pairs {
		buckets.insert((format!("P{pair}"), span), events([(AccumulatorOp::Add, (ws.to_order(), 1.0))]));
	}
	let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
	engine.apply(
		store,
		buckets,
		&order,
		seal_key,
		EntryMapAccumulator::<u64, f64>::default,
		|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
			(!v.is_empty()).then(|| v.values().sum::<f64>())
		},
		|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
	)
	.expect("apply");
}

#[test]
fn pairs_that_open_one_start_in_one_batch_share_one_index_row() {
	// One row per pair must never come back, otherwise every new window costs its own index write.
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));

	feed_pairs(&mut engine, &mut store, 2, window_at(0));

	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 1);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
}

#[test]
fn pairs_past_one_index_row_spill_into_a_second_and_every_one_still_seals() {
	// A window dropped at the row cap is never listed, so its rows must never outlive the seal.
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));

	feed_pairs(&mut engine, &mut store, 513, window_at(0));

	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 2);
	assert_eq!(store.accumulator_count(), 513, "precondition: every pair holds its window");

	engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 0, "every listed window must be freed");
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
}

#[test]
fn a_window_emptied_before_its_seal_is_still_freed_by_it() {
	// An emptied window must stay in the fold, otherwise its row is left behind for good.
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	retract_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	assert_eq!(store.accumulator_count(), 1, "precondition: the emptied window keeps its row until it seals");

	engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 0);
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
}

#[test]
fn a_refilled_window_is_not_listed_again_and_inserts_under_a_new_row() {
	// A refill must never reuse the withdrawn row number, otherwise a sink sees an insert for a row it removed.
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	let opened = feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	retract_group(&mut engine, &mut store, "P", window_at(0), 1.0);

	let refilled = feed_group(&mut engine, &mut store, "P", window_at(0), 2.0);

	assert_eq!(refilled.iter().map(|result| result.kind).collect::<Vec<_>>(), vec![EmitKind::Insert]);
	assert_ne!(refilled[0].row_number, opened[0].row_number);
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 1, "the window must stay listed exactly once");
}

#[test]
fn a_window_without_output_is_not_recomputed_by_a_batch_that_does_not_touch_it() {
	// A kept entry must never publish from another window's batch, otherwise keeping it changes the emitted rows.
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	let warm = |engine: &mut Engine, store: &mut CountingStore, ws: ByDateTime| {
		let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
		let span = WindowSpan::for_coord(ws, millis(WINDOW));
		buckets.insert(("P".to_string(), span), events([(AccumulatorOp::Add, (ws.to_order(), 1.0))]));
		let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
		engine.apply(
			store,
			buckets,
			&order,
			seal_key,
			EntryMapAccumulator::<u64, f64>::default,
			|_g: &String, s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, p: Option<&f64>| {
				(s.start == window_at(0) || p.is_some()).then(|| v.values().sum::<f64>())
			},
			|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
		)
		.expect("apply")
	};
	let silent = warm(&mut engine, &mut store, window_at(WINDOW));
	assert!(silent.is_empty(), "precondition: the later window has no carry yet and publishes nothing");

	let late = warm(&mut engine, &mut store, window_at(0));

	assert_eq!(late.iter().map(|result| result.span.start).collect::<Vec<_>>(), vec![window_at(0)]);
}

#[test]
fn a_fresh_engine_seals_the_due_rows_an_earlier_engine_left_in_the_store() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	feed_group(&mut engine, &mut store, "Q", window_at(0), 1.0);

	let mut engine = Engine::new(carry_config(None));
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
	engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 0);
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
}

#[test]
fn a_due_row_whose_meta_is_missing_fails_the_seal() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
	store.data.retain(|key, _| !CountingStore::is_meta(key));

	let err = engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap_err();

	assert!(format!("{err:?}").contains("names a group with no meta"), "unexpected error: {err:?}");
}

#[test]
fn a_seal_with_a_forget_set_drops_each_idle_pair_once_and_a_second_seal_drops_none() {
	let mut store = CountingStore::default();
	let config = TumblingCarryConfig::builder(WindowEngineConfig::builder().build())
		.idle_forget(Some(millis(10 * WINDOW)))
		.seals(true)
		.build();
	let mut engine = Engine::new(config);
	for pair in 0..5u64 {
		feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(0), 1.0);
	}

	let dropped: Vec<usize> =
		(0..2).map(|_| engine.seal_due(&mut store, window_at(20 * WINDOW), seal_key).unwrap()).collect();

	assert_eq!(dropped, vec![5, 0], "every idle pair must be dropped by the first seal and none by the second");
	assert_eq!(store.accumulator_count(), 0);
	assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
	assert_eq!(store.meta_entry_count(), 0);
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
}

#[test]
fn a_seal_folds_every_window_below_the_output_watermark_of_every_group_and_forgets_its_rows() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
		feed_group(&mut engine, &mut store, "ETH", window_at(i * WINDOW), i as f64);
	}
	assert_eq!(
		(store.accumulator_count(), store.row_mapping_count()),
		(20, 0),
		"carry keeps rows in its window entries, never in mappings"
	);

	let dropped = engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();

	assert_eq!(dropped, 0, "both groups still have windows at or past first admitted");
	assert_eq!(store.accumulator_count(), 10, "windows 5..9 of each group must keep their accumulators");
	assert_eq!(store.row_mapping_count(), 0, "a seal must not mint a mapping for a folded window");
	assert_eq!(store.meta_entry_count(), 2, "a group with live windows keeps its meta");
}

#[test]
fn a_seal_keeps_the_window_that_starts_exactly_at_the_output_watermark() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..3u64 {
		feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
	}

	engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 2, "only the window below first admitted folds");
}

#[test]
fn a_seal_frees_the_windows_of_a_dead_group_before_it_drops_the_meta() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(idle_config(millis(10 * WINDOW)));
	for i in 0..10u64 {
		feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
	}

	let dropped = engine.seal_due(&mut store, window_at(100 * WINDOW), seal_key).unwrap();

	assert_eq!(dropped, 1);
	assert_eq!(store.accumulator_count(), 0, "a dead group must not leave accumulator rows behind");
	assert_eq!(store.row_mapping_count(), 0, "a dead group must not leave row-number mappings behind");
	assert_eq!(store.meta_entry_count(), 0);
}

#[test]
fn an_idle_group_keeps_its_meta_and_carries_its_sealed_close_into_its_next_window() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
	}

	let dropped = engine.seal_due(&mut store, window_at(100 * WINDOW), seal_key).unwrap();

	assert_eq!(dropped, 0, "without forget an idle group's meta must stay");
	assert_eq!(
		(store.accumulator_count(), store.row_mapping_count(), store.meta_entry_count()),
		(0, 0, 1),
		"an idle group must give back every window row and keep only its meta"
	);
	let results = feed_carrying(&mut engine, &mut store, window_at(200 * WINDOW), 200 * WINDOW, 100.0);
	let window_200 =
		results.iter().find(|r| r.span.start == window_at(200 * WINDOW)).expect("window 200 published");
	assert_eq!(window_200.value, 100.0 + 9.0, "window 200 must carry in window 9's close across the idle gap");
}

#[test]
fn an_idle_group_keeps_its_meta_until_it_is_idle_past_first_admitted_by_more_than_forget() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(idle_config(millis(10 * WINDOW)));
	for i in 0..10u64 {
		feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
	}

	let kept = engine.seal_due(&mut store, window_at(19 * WINDOW), seal_key).unwrap();
	assert_eq!((kept, store.meta_entry_count()), (0, 1), "window 9 plus a 10-window forget is not below 19");
	let dropped = engine.seal_due(&mut store, window_at(20 * WINDOW), seal_key).unwrap();
	assert_eq!((dropped, store.meta_entry_count()), (1, 0), "window 9 plus a 10-window forget is below 20");

	let results = feed_carrying(&mut engine, &mut store, window_at(30 * WINDOW), 30 * WINDOW, 100.0);
	let window_30 = results.iter().find(|r| r.span.start == window_at(30 * WINDOW)).expect("window 30 published");
	assert_eq!(window_30.value, 100.0 + 1000.0, "a dropped meta carries nothing, so the next window starts fresh");
}

#[test]
fn a_group_that_appears_after_every_other_went_idle_still_folds() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..3u64 {
		feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
	}
	engine.seal_due(&mut store, window_at(10 * WINDOW), seal_key).unwrap();
	for i in 20..24u64 {
		feed_group(&mut engine, &mut store, "ETH", window_at(i * WINDOW), i as f64);
	}
	assert_eq!(store.accumulator_count(), 4, "precondition: only ETH's four windows hold rows");

	engine.seal_due(&mut store, window_at(30 * WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 0, "ETH's windows are all below first admitted and must fold");
}

#[test]
fn a_window_after_the_seal_still_carries_in_from_the_folded_windows() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
	}
	engine.seal_due(&mut store, window_at(9 * WINDOW), seal_key).unwrap();

	let results = feed_carrying(&mut engine, &mut store, window_at(9 * WINDOW), 9 * WINDOW + 1, 100.0);

	let window_9 = results.iter().find(|r| r.span.start == window_at(9 * WINDOW)).expect("window 9 recomputed");
	assert_eq!(window_9.value, 109.0 + 8.0, "window 9 must carry in window 8's close, not restart");
}

#[test]
fn a_forgetting_store_gets_one_marker_per_closed_window_and_keeps_the_rows_for_the_flush() {
	let mut store = CountingStore {
		forgets: true,
		..CountingStore::default()
	};
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
	}

	engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();

	assert_eq!(store.keyspace_count(KeyspaceId::FORGET_PASS_QUEUE), 5, "every closed window must be named");
	assert!(
		store.data.iter().all(|(key, row)| {
			!OperatorStateKey::decode_inner(key)
				.is_some_and(|(_, keyspace, _)| keyspace == KeyspaceId::FORGET_PASS_QUEUE)
				|| row.body() == FORGOTTEN_AT_FLUSH
		}),
		"a queue row without the marker would be drained inline instead"
	);
	assert_eq!(store.accumulator_count(), 10, "the rows belong to the flush now");
	assert_eq!(store.row_mapping_count(), 0, "carry writes no mapping for the flush to carry");
	assert_eq!(store.meta_entry_count(), 1, "the group itself stays open");
}

#[test]
fn a_store_that_cannot_forget_at_flush_deletes_inline_and_writes_no_marker() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
	}

	engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();

	assert_eq!(store.keyspace_count(KeyspaceId::FORGET_PASS_QUEUE), 0);
	assert_eq!(store.accumulator_count(), 5);
}

#[test]
fn a_late_event_after_a_forget_cannot_bring_the_closed_window_back() {
	let mut store = CountingStore {
		forgets: true,
		..CountingStore::default()
	};
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
	}
	engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();
	let before = (store.accumulator_count(), store.row_mapping_count());

	let results = feed_carrying(&mut engine, &mut store, window_at(2 * WINDOW), 2 * WINDOW + 1, 100.0);

	assert!(results.is_empty(), "a closed window must not publish again");
	assert_eq!((store.accumulator_count(), store.row_mapping_count()), before);
}

#[test]
fn a_window_folded_by_a_seal_takes_no_further_events() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
	}
	engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();
	let before = (store.accumulator_count(), store.row_mapping_count());

	let results = feed_carrying(&mut engine, &mut store, window_at(2 * WINDOW), 2 * WINDOW + 1, 100.0);

	assert!(results.is_empty(), "a folded window must not publish again");
	assert_eq!(
		(store.accumulator_count(), store.row_mapping_count()),
		before,
		"a late event for a folded window must not recreate its rows"
	);
}

#[test]
fn successive_seals_keep_folding_as_the_output_watermark_rises() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..10u64 {
		feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
	}

	engine.seal_due(&mut store, window_at(3 * WINDOW), seal_key).unwrap();
	assert_eq!(store.accumulator_count(), 7);
	engine.seal_due(&mut store, window_at(3 * WINDOW), seal_key).unwrap();
	assert_eq!(store.accumulator_count(), 7, "a repeat at the same first admitted changes nothing");
	engine.seal_due(&mut store, window_at(6 * WINDOW), seal_key).unwrap();

	assert_eq!(store.accumulator_count(), 4, "a higher first admitted must fold the newly sealed windows");
}

#[test]
fn without_immutable_every_window_accumulator_is_kept() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	for i in 0..60u64 {
		feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
	}
	assert_eq!(
		store.accumulator_count(),
		60,
		"with no immutable the carry engine keeps every window's accumulator row"
	);
}

#[test]
fn terminal_remove_after_restart_uses_persisted_last_output() {
	let mut store = CountingStore::default();

	let mut engine = Engine::new(carry_config(None));
	feed(&mut engine, &mut store, event_coord_at_millis(0), 5.0);

	let mut engine = Engine::new(carry_config(None));
	let span = WindowSpan::for_coord(event_coord_at_millis(0), millis(WINDOW));
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	buckets.insert(
		("BTC".to_string(), span),
		events([(AccumulatorOp::Remove, (event_coord_at_millis(0).to_order(), 5.0))]),
	);
	let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
	let withdrawn: Vec<WindowResult<String, ByDateTime, f64>> = engine
		.apply(
			&mut store,
			buckets,
			&order,
			|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
			EntryMapAccumulator::<u64, f64>::default,
			|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
				(!v.is_empty()).then(|| v.values().sum::<f64>())
			},
			|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
		)
		.expect("apply");

	assert_eq!(withdrawn.len(), 1, "emptying the window emits exactly one terminal diff");
	assert_eq!(
		withdrawn[0].kind,
		EmitKind::Remove,
		"the window emptied under retraction, so the last published row must be withdrawn"
	);
	assert_eq!(
		withdrawn[0].value, 5.0,
		"the withdrawn value is the persisted last_output, recovered across the restart"
	);
}

#[test]
fn last_output_survives_lru_eviction() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));

	let mut published_g00: Vec<WindowResult<String, ByDateTime, f64>> = Vec::new();
	for i in 0..11u64 {
		let group = format!("G{i:02}");
		let out = feed_group(&mut engine, &mut store, &group, event_coord_at_millis(0), (i + 1) as f64);
		if i == 0 {
			published_g00 = out;
		}
	}
	assert_eq!(published_g00.len(), 1);
	assert!(matches!(published_g00[0].kind, EmitKind::Insert));
	assert_eq!(published_g00[0].value, 1.0);

	let span = WindowSpan::for_coord(event_coord_at_millis(0), millis(WINDOW));
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	buckets.insert(
		("G00".to_string(), span),
		events([(AccumulatorOp::Remove, (event_coord_at_millis(0).to_order(), 1.0))]),
	);
	let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
	let withdrawn: Vec<WindowResult<String, ByDateTime, f64>> = engine
		.apply(
			&mut store,
			buckets,
			&order,
			|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
			EntryMapAccumulator::<u64, f64>::default,
			|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
				(!v.is_empty()).then(|| v.values().sum::<f64>())
			},
			|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
		)
		.expect("apply");

	assert_eq!(withdrawn.len(), 1, "emptying the evicted window emits exactly one terminal diff");
	assert_eq!(
		withdrawn[0].kind,
		EmitKind::Remove,
		"the evicted window emptied under retraction, so the last published row must be withdrawn"
	);
	assert_eq!(
		withdrawn[0].value, 1.0,
		"the withdrawn value is the persisted last_output for G00, recovered after eviction"
	);
	assert_eq!(
		withdrawn[0].row_number, published_g00[0].row_number,
		"the withdrawal targets the same row that was published for G00"
	);
}

#[test]
fn row_numbers_follow_the_arrival_order_across_groups_not_the_group_order() {
	let mut store = CountingStore::default();
	let mut engine = Engine::new(carry_config(None));
	let w0 = WindowSpan::for_coord(event_coord_at_millis(0), millis(WINDOW));
	let w1 = WindowSpan::for_coord(event_coord_at_millis(WINDOW as i64), millis(WINDOW));
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	for (group, span, price) in [("A", w0, 1.0), ("B", w0, 2.0), ("A", w1, 3.0), ("B", w1, 4.0)] {
		buckets.insert(
			(group.to_string(), span),
			events([(AccumulatorOp::Add, (span.start.to_order(), price))]),
		);
	}
	let order: Vec<(String, WindowSpan<ByDateTime>)> =
		vec![("A".to_string(), w0), ("B".to_string(), w0), ("A".to_string(), w1), ("B".to_string(), w1)];
	let results: Vec<WindowResult<String, ByDateTime, f64>> = engine
		.apply(
			&mut store,
			buckets,
			&order,
			|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
			EntryMapAccumulator::<u64, f64>::default,
			|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
				(!v.is_empty()).then(|| v.values().sum::<f64>())
			},
			|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
		)
		.expect("apply");

	assert_eq!(results.len(), 4, "every opened window publishes exactly once");
	assert!(results.iter().all(|r| r.kind == EmitKind::Insert), "every window is new, so every emit is an insert");
	let mut by_row: Vec<(u64, String, ByDateTime)> =
		results.iter().map(|r| (r.row_number.0, r.group.clone(), r.span.start)).collect();
	by_row.sort();
	let numbered: Vec<(String, ByDateTime)> = by_row.into_iter().map(|(_, g, s)| (g, s)).collect();
	assert_eq!(
		numbered,
		vec![
			("A".to_string(), w0.start),
			("B".to_string(), w0.start),
			("A".to_string(), w1.start),
			("B".to_string(), w1.start)
		],
		"row numbers must rise in arrival order, interleaving the groups, exactly like the native window"
	);
}

#[test]
fn carry_meta_projects_its_high_water_independently_of_its_window_map() {
	let mut meta: CarryMeta<ByDateTime, i64, i64> = CarryMeta::default();
	let empty_bytes = meta.encode_state().unwrap();
	assert_eq!(
		decode::<CarryMeta<ByDateTime, i64, i64>>(&empty_bytes).unwrap().high_water.map(|hw| hw.to_order()),
		None,
		"a default CarryMeta has no high water"
	);

	meta.high_water = Some(event_coord_at_millis(99));
	meta.windows.insert(
		event_coord_at_millis(10),
		WindowEntry {
			row: Some(RowNumber(5)),
			span: WindowSpan::new(event_coord_at_millis(10), event_coord_at_millis(20)),
			carry_out: Some(7i64),
			last_output: Some(3i64),
			first_time: at_millis(10),
		},
	);
	let bytes = meta.encode_state().unwrap();
	let projected = decode::<CarryMeta<ByDateTime, i64, i64>>(&bytes).unwrap().high_water.map(|hw| hw.to_order());
	assert_eq!(projected, Some(order(99)), "the populated window map must not disturb the high water");
}
