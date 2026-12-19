// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	ops::Bound,
};

use reifydb_codec::row::operator::state::decode;
use reifydb_core::{
	common::OnEmpty,
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::due::RollingAgeOutKey,
		state::{KeyspaceId, group::GroupId},
	},
	metrics::heap::HeapSize,
	state::{timer::StateStore, typed::SuffixBytes},
};
use reifydb_macro::operator_state;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{datetime::DateTime, duration::Duration},
};

use super::{
	EmitKind, PaneEngine, PaneEvents, PaneGroups, PaneOp, PaneSpans, RollingEmit, RollingIndexEntry, RollingPane,
};
use crate::{
	operator::{host::TxnHostContext, state::tests::MockStore},
	transaction::tests::FlowTxn,
	window::{
		accumulator::{CountedAccumulator, MergeAccumulator, UnmergeAccumulator, WindowAccumulator},
		coord::ByDateTime,
		engine::{
			daba::Merge,
			pane::panes::{Panes, pane_of, pane_range},
			publish::RowPublisher,
		},
		meta::NoKey,
	},
};

#[operator_state]
#[derive(Clone, Debug, Default, PartialEq)]
struct Bag {
	rows: BTreeMap<u64, i64>,
}

impl HeapSize for Bag {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for Bag {
	type Contributions = Vec<(u64, i64)>;
	type Output = Vec<(u64, i64)>;

	fn add(&mut self, contributions: &[(u64, i64)]) {
		for contribution in contributions {
			self.rows.insert(contribution.0, contribution.1);
		}
	}

	fn remove(&mut self, contributions: &[(u64, i64)]) {
		for contribution in contributions {
			self.rows.remove(&contribution.0);
		}
	}

	fn finalize(&self) -> Option<Vec<(u64, i64)>> {
		(!self.rows.is_empty()).then(|| self.rows.iter().map(|(row, value)| (*row, *value)).collect())
	}
}

impl MergeAccumulator for Bag {
	fn merge(&mut self, other: &Self) {
		self.rows.extend(other.rows.iter().map(|(row, value)| (*row, *value)));
	}
}

impl UnmergeAccumulator for Bag {
	fn unmerge(&mut self, other: &Self) {
		for row in other.rows.keys() {
			self.rows.remove(row);
		}
	}
}

type Engine = PaneEngine<u32, ByDateTime, Bag>;

struct Lcg(u64);

impl Lcg {
	fn below(&mut self, bound: u64) -> u64 {
		self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
		(self.0 >> 33) % bound
	}
}

fn ms(millis: u64) -> ByDateTime {
	ByDateTime(DateTime::from_millis(i64::try_from(millis).unwrap()))
}

fn span(millis: u64) -> Duration {
	Duration::from_milliseconds(millis as i64).unwrap()
}

#[derive(Clone, Copy)]
struct Shape {
	size: u64,
	running: bool,
	lag: u64,
	drop: u64,
	immutable: Option<u64>,
}

fn engine(shape: Shape) -> Engine {
	let spans = PaneSpans {
		size: span(shape.size),
		lag: span(shape.lag),
		drop: span(shape.drop),
		retract: span(shape.immutable.unwrap_or(shape.drop)),
	};
	if shape.running {
		Engine::running(spans)
	} else {
		Engine::queue(spans, Merge::of())
	}
}

#[derive(Default)]
struct Model {
	panes: BTreeMap<u32, BTreeMap<u64, BTreeMap<u64, i64>>>,
	newest: HashMap<u32, u64>,
}

impl Model {
	fn cutoff(&self, shape: Shape, group: u32, clock: Option<u64>) -> Option<u64> {
		let own = self.newest.get(&group).and_then(|newest| newest.checked_sub(shape.lag + shape.size));
		match (clock, own) {
			(Some(clock), Some(own)) => Some(clock.max(own)),
			(clock, own) => clock.or(own),
		}
	}

	fn admits(&self, shape: Shape, group: u32, pane: u64, cutoff: Option<u64>, retraction: bool) -> bool {
		if self.cutoff(shape, group, cutoff).is_some_and(|cutoff| pane <= cutoff) {
			return false;
		}
		let line = if retraction {
			shape.immutable.unwrap_or(shape.drop)
		} else {
			shape.drop
		};
		self.newest.get(&group).is_none_or(|newest| pane >= newest.saturating_sub(line))
	}

	fn age_out(&mut self, shape: Shape, group: u32, clock: Option<u64>) {
		if let Some(cutoff) = self.cutoff(shape, group, clock)
			&& let Some(panes) = self.panes.get_mut(&group)
		{
			panes.retain(|pane, _| *pane > cutoff);
		}
		self.forget(group);
	}

	fn forget(&mut self, group: u32) {
		if self.panes.get(&group).is_some_and(|panes| panes.values().all(BTreeMap::is_empty)) {
			self.panes.remove(&group);
			self.newest.remove(&group);
		}
	}

	fn output(&self, shape: Shape, group: u32) -> Option<Vec<(u64, i64)>> {
		let output = self.newest.get(&group)?.checked_sub(shape.lag)?;
		let rows: BTreeMap<u64, i64> = self
			.panes
			.get(&group)?
			.range(..=output)
			.flat_map(|(_, rows)| rows.iter().map(|(row, value)| (*row, *value)))
			.collect();
		(!rows.is_empty()).then(|| rows.into_iter().collect())
	}
}

fn drive(shape: Shape, seed: u64) -> (usize, u64, usize) {
	let mut engine = engine(shape);
	let mut store = MockStore::default();
	let mut rng = Lcg(seed | 1);
	let mut model = Model::default();
	let mut published: HashMap<u32, Vec<(u64, i64)>> = HashMap::new();
	let mut live: Vec<(u32, u64, u64, i64)> = Vec::new();
	let (mut base, mut row, mut cutoff) = (1_000u64, 0u64, None::<u64>);
	let (mut emitted, mut dropped, mut aged_out) = (0usize, 0u64, 0usize);
	for round in 0..400u64 {
		let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
		let mut admitted: Vec<(u32, u64, u64, i64, bool)> = Vec::new();
		let mut round_dropped = 0u64;
		let mut push = |model: &Model, group: u32, pane: u64, row: u64, value: i64, add: bool| {
			let events = &mut groups
				.entry(group)
				.or_insert_with(|| {
					(GroupId::hashed(Hash128(1_000 + group as u128)), PaneEvents::default())
				})
				.1;
			if add {
				events.insert(ms(pane), row, (row, value));
			} else {
				events.remove(ms(pane), row, (row, value));
			}
			if model.admits(shape, group, pane, cutoff, !add) {
				admitted.push((group, pane, row, value, add));
			} else {
				round_dropped += 1;
			}
		};
		if round % 2 == 1 && !live.is_empty() {
			let (group, pane, gone, value) = live.swap_remove(rng.below(live.len() as u64) as usize);
			push(&model, group, pane, gone, value, false);
		}
		for _ in 0..=rng.below(3) {
			row += 1;
			let group = rng.below(3) as u32;
			let pane = base.saturating_sub(rng.below(12));
			let value = rng.below(100) as i64;
			push(&model, group, pane, row, value, true);
			live.push((group, pane, row, value));
		}
		let touched: Vec<u32> = admitted.iter().map(|(group, ..)| *group).collect();
		for (group, pane, row, value, add) in admitted {
			let rows = model.panes.entry(group).or_default().entry(pane).or_default();
			if add {
				rows.insert(row, value);
			} else {
				rows.remove(&row);
			}
			let newest = model.newest.entry(group).or_insert(pane);
			*newest = (*newest).max(pane);
		}
		if round % 9 == 8 {
			cutoff = Some(base.saturating_sub(40));
		}
		for group in touched {
			model.age_out(shape, group, cutoff);
		}
		let order: Vec<_> = groups.keys().cloned().collect();
		let applied = engine
			.apply(
				&mut store,
				groups,
				&order,
				cutoff.map(ms),
				&Bag::default,
				&RowPublisher {
					key: Some(&|_: &u32| Ok(NoKey)),
					finalize: &|_: &u32, _: ByDateTime, bag: &Bag| bag.finalize(),
					on_empty: OnEmpty::Remove,
					empty: &|_| Ok(None),
				},
			)
			.unwrap();
		assert_eq!(
			applied.sealed_drops + applied.immutable_drops,
			round_dropped,
			"seed {seed} round {round}: the engine dropped a different count than the lines allow"
		);
		dropped += round_dropped;
		let mut emits = applied.emits;
		if round % 13 == 12 {
			let at = base.saturating_sub(30);
			cutoff = Some(cutoff.map_or(at, |c| c.max(at)));
			let groups: Vec<u32> = model.panes.keys().copied().collect();
			for group in groups {
				model.age_out(shape, group, cutoff);
			}
			let out = engine
				.age_out_due(
					&mut store,
					ms(cutoff.unwrap()),
					&RowPublisher::<_, NoKey, _, _, _> {
						key: None,
						finalize: &|_: &u32, _: ByDateTime, bag: &Bag| bag.finalize(),
						on_empty: OnEmpty::Remove,
						empty: &|_| Ok(None),
					},
				)
				.unwrap();
			aged_out += out.len();
			emits.extend(out);
		}
		for emit in emits {
			emitted += 1;
			match emit.post {
				Some(post) => published.insert(emit.group, post.last_value),
				None => published.remove(&emit.group),
			};
		}
		for group in 0..3u32 {
			assert_eq!(
				published.get(&group).cloned(),
				model.output(shape, group),
				"seed {seed} round {round}: group {group} publishes a window the panes disagree with"
			);
		}
		live.retain(|(group, pane, row, _)| {
			model.panes
				.get(group)
				.and_then(|panes| panes.get(pane))
				.is_some_and(|rows| rows.contains_key(row))
		});
		base += rng.below(3);
	}
	(emitted, dropped, aged_out)
}

fn shapes() -> Vec<Shape> {
	let mut shapes = Vec::new();
	for running in [true, false] {
		for lag in [0, 3] {
			for immutable in [None, Some(9)] {
				shapes.push(Shape {
					size: 25,
					running,
					lag,
					drop: 4,
					immutable,
				});
			}
		}
	}
	shapes
}

#[test]
fn both_folds_publish_exactly_the_panes_of_a_brute_force_window() {
	for shape in shapes() {
		for seed in 0..12 {
			let (emitted, dropped, aged_out) = drive(shape, seed);
			assert!(emitted > 300, "the churn must publish often, emitted {emitted}");
			assert!(dropped > 10, "late rows must reach the seal and retract lines, dropped {dropped}");
			assert!(aged_out > 0, "the age out pass must emit, aged out {aged_out}");
		}
	}
}

#[test]
fn a_call_on_a_long_window_reads_a_bounded_number_of_pane_rows() {
	for running in [true, false] {
		let shape = Shape {
			size: 60_000,
			running,
			lag: 0,
			drop: 4,
			immutable: None,
		};
		let mut engine = engine(shape);
		let mut store = MockStore::default();
		let group = GroupId::hashed(Hash128(1));
		let mut visited = Vec::new();
		for pane in 1_000..3_000u64 {
			let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
			let mut events = PaneEvents::default();
			events.insert(ms(pane), pane, (pane, 1));
			groups.insert(1, (group, events));
			let before = store.rows_visited();
			let order: Vec<_> = groups.keys().cloned().collect();
			engine.apply(
				&mut store,
				groups,
				&order,
				None,
				&Bag::default,
				&RowPublisher {
					key: Some(&|_: &u32| Ok(NoKey)),
					finalize: &|_: &u32, _: ByDateTime, bag: &Bag| bag.finalize(),
					on_empty: OnEmpty::Remove,
					empty: &|_| Ok(None),
				},
			)
			.unwrap();
			visited.push(store.rows_visited() - before);
		}
		assert_eq!(store.pane_count(), 2_000, "every pane must still be held");
		let worst = visited[100..].iter().max().copied().unwrap();
		assert!(worst <= 16, "running {running}: one call visited {worst} pane rows out of 2000");
	}
}

#[operator_state]
#[derive(Clone, Debug, Default, PartialEq)]
struct Tally {
	n: u64,
	sum: i64,
	raw: Vec<i64>,
}

impl HeapSize for Tally {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for Tally {
	type Contributions = Vec<(u64, i64)>;
	type Output = i64;

	fn add(&mut self, contributions: &[(u64, i64)]) {
		for contribution in contributions {
			self.n += 1;
			self.sum += contribution.1;
			self.raw.push(contribution.1);
		}
	}

	fn remove(&mut self, contributions: &[(u64, i64)]) {
		for contribution in contributions {
			self.n -= 1;
			self.sum -= contribution.1;
			if let Some(at) = self.raw.iter().position(|value| *value == contribution.1) {
				self.raw.remove(at);
			}
		}
	}

	fn finalize(&self) -> Option<i64> {
		(self.n > 0).then_some(self.sum)
	}
}

impl MergeAccumulator for Tally {
	fn merge(&mut self, other: &Self) {
		self.n += other.n;
		self.sum += other.sum;
		self.raw.extend_from_slice(&other.raw);
	}

	fn compact(&mut self) {
		self.raw.clear();
	}
}

#[test]
fn queued_panes_are_compacted_by_their_partial_write_and_never_rewritten_on_queue_entry() {
	let spans = PaneSpans {
		size: span(60),
		lag: span(0),
		drop: span(4),
		retract: span(4),
	};
	let mut engine: PaneEngine<u32, ByDateTime, Tally> = PaneEngine::queue(spans, Merge::of());
	let mut store = MockStore::default();
	let group = GroupId::hashed(Hash128(7));
	let mut rng = Lcg(5);
	let (mut partials, mut raw_queued) = (0usize, 0usize);
	for pane in 1_000..1_400u64 {
		let mut events = PaneEvents::default();
		for row in 0..=rng.below(3) {
			events.insert(ms(pane), pane * 10 + row, (pane * 10 + row, rng.below(50) as i64));
		}
		let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
		groups.insert(1, (group, events));
		let order: Vec<_> = groups.keys().cloned().collect();
		engine.apply(
			&mut store,
			groups,
			&order,
			None,
			&Tally::default,
			&RowPublisher {
				key: Some(&|_: &u32| Ok(NoKey)),
				finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
				on_empty: OnEmpty::Remove,
				empty: &|_| Ok(None),
			},
		)
		.unwrap();
		let queue_line = engine.lines(ms(pane)).queue.unwrap_or(0);
		for (key, row) in store.state_page(pane_range(group, Bound::Unbounded, Bound::Unbounded), None).unwrap()
		{
			let stored = pane_of(&key).unwrap();
			let row = decode::<RollingPane<CountedAccumulator<Tally>>>(&row).unwrap();
			match &row.partial {
				Some(partial) => {
					partials += 1;
					assert!(
						row.pane.inner().raw.is_empty() && partial.inner().raw.is_empty(),
						"pane {stored}: a stored partial sits next to raw samples"
					);
				}
				None if stored <= queue_line && !row.pane.inner().raw.is_empty() => raw_queued += 1,
				None => {}
			}
		}
	}
	assert!(partials > 1_000, "the queue must convert panes often, saw {partials} partial rows");
	assert!(raw_queued > 0, "every queued pane was rewritten compacted before its partial write");
}

type Emits = Vec<RollingEmit<u32, NoKey, i64>>;

fn tally_engine() -> PaneEngine<u32, ByDateTime, Tally> {
	let spans = PaneSpans {
		size: span(60),
		lag: span(0),
		drop: span(0),
		retract: span(0),
	};
	PaneEngine::queue(spans, Merge::of())
}

fn no_empty(_: &i64) -> Result<Option<i64>, ValueError> {
	Ok(None)
}

fn tally_insert(
	engine: &mut PaneEngine<u32, ByDateTime, Tally>,
	store: &mut MockStore,
	pane: u64,
	value: i64,
	cutoff: Option<u64>,
	zero: Option<&dyn Fn(&i64) -> Result<Option<i64>, ValueError>>,
) -> Emits {
	let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
	let mut events = PaneEvents::default();
	events.insert(ms(pane), pane, (pane, value));
	groups.insert(1, (GroupId::hashed(Hash128(1)), events));
	let order: Vec<_> = groups.keys().cloned().collect();
	engine.apply(
		store,
		groups,
		&order,
		cutoff.map(ms),
		&Tally::default,
		&RowPublisher {
			key: Some(&|_: &u32| Ok(NoKey)),
			finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
			on_empty: zero.map_or(OnEmpty::Remove, |_| OnEmpty::Zero),
			empty: zero.unwrap_or(&no_empty),
		},
	)
	.unwrap()
	.emits
}

fn tally_age_out(
	engine: &mut PaneEngine<u32, ByDateTime, Tally>,
	store: &mut MockStore,
	cutoff: u64,
	zero: Option<&dyn Fn(&i64) -> Result<Option<i64>, ValueError>>,
) -> Emits {
	engine.age_out_due(
		store,
		ms(cutoff),
		&RowPublisher {
			key: None,
			finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
			on_empty: zero.map_or(OnEmpty::Remove, |_| OnEmpty::Zero),
			empty: zero.unwrap_or(&no_empty),
		},
	)
	.unwrap()
}

fn only_update(emits: &Emits) -> (u64, i64, u64, i64) {
	let [emit] = emits.as_slice() else {
		panic!("exactly one emit expected, got {}", emits.len());
	};
	let (Some(prior), Some(post)) = (&emit.prior, &emit.post) else {
		panic!("an update expected, got {:?}", emit.kind());
	};
	(prior.row_number, prior.last_value, post.row_number, post.last_value)
}

#[test]
fn an_emptied_window_updates_to_its_zero_row_keeps_the_row_number_and_leaves_the_due_index() {
	let zero = |prior: &i64| -> Result<Option<i64>, ValueError> { Ok((*prior != 0).then_some(0)) };
	let zero: Option<&dyn Fn(&i64) -> Result<Option<i64>, ValueError>> = Some(&zero);
	let mut engine = tally_engine();
	let mut store = MockStore::default();
	let [inserted] = tally_insert(&mut engine, &mut store, 1_000, 5, None, zero).try_into().ok().unwrap();
	let row = inserted.post.as_ref().expect("the first trade inserts").row_number;

	let emptied = tally_age_out(&mut engine, &mut store, 1_100, zero);
	assert_eq!(only_update(&emptied), (row, 5, row, 0), "the emptied window must update to zero in place");
	assert_eq!(engine.earliest_age_out(&mut store).unwrap(), None, "a zero row must leave the due index");
	assert!(
		tally_age_out(&mut engine, &mut store, 1_200, zero).is_empty(),
		"a later age out must not emit the zero row again"
	);

	let traded = tally_insert(&mut engine, &mut store, 1_300, 7, Some(1_240), zero);
	assert_eq!(only_update(&traded), (row, 0, row, 7), "the next trade must update from the zero row");
	assert!(engine.earliest_age_out(&mut store).unwrap().is_some(), "a traded row must be indexed again");

	let again = tally_age_out(&mut engine, &mut store, 1_400, zero);
	assert_eq!(only_update(&again), (row, 7, row, 0), "a re-traded row must empty to zero again");
}

#[test]
fn a_retraction_that_empties_the_window_zeroes_once_and_the_later_age_out_stays_silent() {
	let zero = |prior: &i64| -> Result<Option<i64>, ValueError> { Ok((*prior != 0).then_some(0)) };
	let zero: Option<&dyn Fn(&i64) -> Result<Option<i64>, ValueError>> = Some(&zero);
	let mut engine = tally_engine();
	let mut store = MockStore::default();
	let [inserted] = tally_insert(&mut engine, &mut store, 1_000, 5, None, zero).try_into().ok().unwrap();
	let row = inserted.post.as_ref().expect("the first trade inserts").row_number;
	let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
	let mut events = PaneEvents::default();
	events.remove(ms(1_000), 1_000, (1_000, 5));
	groups.insert(1, (GroupId::hashed(Hash128(1)), events));
	let order: Vec<_> = groups.keys().cloned().collect();
	let retracted = engine
		.apply(
			&mut store,
			groups,
			&order,
			None,
			&Tally::default,
			&RowPublisher {
				key: Some(&|_: &u32| Ok(NoKey)),
				finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
				on_empty: zero.map_or(OnEmpty::Remove, |_| OnEmpty::Zero),
				empty: zero.unwrap_or(&no_empty),
			},
		)
		.unwrap()
		.emits;
	assert_eq!(only_update(&retracted), (row, 5, row, 0), "the retraction must zero the row in place");
	assert!(
		tally_age_out(&mut engine, &mut store, 1_100, zero).is_empty(),
		"the age out of an already-zero row must emit nothing"
	);
	assert_eq!(engine.earliest_age_out(&mut store).unwrap(), None, "the aged out zero row must leave the index");
}

#[test]
fn without_a_zero_action_an_emptied_window_still_removes_its_row() {
	let mut engine = tally_engine();
	let mut store = MockStore::default();
	tally_insert(&mut engine, &mut store, 1_000, 5, None, None);
	let [emptied] = tally_age_out(&mut engine, &mut store, 1_100, None).try_into().ok().unwrap();
	assert_eq!(emptied.kind(), Some(EmitKind::Remove), "the default action must remove the row");
	let [reborn] = tally_insert(&mut engine, &mut store, 1_300, 7, Some(1_240), None).try_into().ok().unwrap();
	assert_eq!(reborn.kind(), Some(EmitKind::Insert), "a removed group must come back as an insert");
}

#[test]
fn fresh_groups_take_row_numbers_in_arrival_order_not_key_order() {
	let mut engine = tally_engine();
	let mut store = MockStore::default();
	let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
	let (mut first, mut second) = (PaneEvents::default(), PaneEvents::default());
	first.insert(ms(1_000), 1, (1_000, 5));
	second.insert(ms(1_000), 2, (1_000, 7));
	groups.insert(1, (GroupId::hashed(Hash128(1)), first));
	groups.insert(2, (GroupId::hashed(Hash128(2)), second));
	let emits = engine
		.apply(
			&mut store,
			groups,
			&[2, 1],
			None,
			&Tally::default,
			&RowPublisher {
				key: Some(&|_: &u32| Ok(NoKey)),
				finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
				on_empty: OnEmpty::Remove,
				empty: &|_| Ok(None),
			},
		)
		.unwrap()
		.emits;
	let mut numbered: Vec<(u64, u32)> = emits
		.iter()
		.map(|emit| (emit.post.as_ref().expect("a fresh group inserts").row_number, emit.group))
		.collect();
	numbered.sort();
	let by_number: Vec<u32> = numbered.into_iter().map(|(_, group)| group).collect();
	assert_eq!(by_number, vec![2, 1], "group 2 arrived first, so it must hold the lower row number");
}

#[test]
fn an_update_pre_without_its_adjacent_post_fails_loud() {
	let paired = "must be an update pre followed right away by its update post";
	let broken: [(&[PaneOp], &str); 3] = [
		(&[PaneOp::UpdatePre], "has no update post"),
		(&[PaneOp::UpdatePost], paired),
		(&[PaneOp::UpdatePre, PaneOp::Insert], paired),
	];
	for (ops, expected) in broken {
		let mut engine = tally_engine();
		let mut store = MockStore::default();
		let mut events = PaneEvents::default();
		for op in ops {
			events.push(*op, ms(1_000), 1, (1_000, 5));
		}
		let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
		groups.insert(1, (GroupId::hashed(Hash128(1)), events));
		let applied = engine.apply(
			&mut store,
			groups,
			&[1],
			None,
			&Tally::default,
			&RowPublisher {
				key: Some(&|_: &u32| Ok(NoKey)),
				finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
				on_empty: OnEmpty::Remove,
				empty: &|_| Ok(None),
			},
		);
		let Err(error) = applied else {
			panic!("{ops:?}: a broken update pair must fail the apply");
		};
		let message = format!("{error:?}");
		assert!(message.contains(expected), "{ops:?}: the apply must fail with {expected:?}, got {message}");
	}
}

fn store_with_a_pane_at(group: GroupId, pane: u64) -> MockStore {
	let mut store = MockStore::default();
	let mut view: Panes<'_, Bag> = Panes::new(&mut store, group, None);
	view.put(
		pane,
		Some(RollingPane {
			pane: Bag::default(),
			partial: None,
		}),
	);
	view.flush().unwrap();
	store
}

#[test]
fn a_pane_scan_outside_the_group_row_bounds_never_reaches_the_store() {
	let group = GroupId::hashed(Hash128(1));
	let mut store = store_with_a_pane_at(group, 15);
	let mut view: Panes<'_, Bag> = Panes::new(&mut store, group, Some((10, 20)));

	assert!(view.scan(Bound::Unbounded, Bound::Included(9)).unwrap().is_empty());
	assert!(view.scan(Bound::Excluded(20), Bound::Unbounded).unwrap().is_empty());

	assert_eq!(store.range_reads(), 0, "a scan that misses the group row bounds must never read the store");
}

#[test]
fn a_pane_scan_inside_the_group_row_bounds_reads_the_store() {
	let group = GroupId::hashed(Hash128(1));
	let mut store = store_with_a_pane_at(group, 15);
	let mut view: Panes<'_, Bag> = Panes::new(&mut store, group, Some((10, 20)));

	let found: Vec<u64> = view.scan(Bound::Included(10), Bound::Included(20)).unwrap().into_keys().collect();

	assert_eq!(found, vec![15], "a scan inside the group row bounds must find the stored pane");
	assert_eq!(store.range_reads(), 1, "a scan inside the group row bounds must read the store exactly once");
}

#[test]
fn a_pane_scan_of_a_group_with_no_group_row_still_reads_the_store() {
	let group = GroupId::hashed(Hash128(1));
	let mut store = store_with_a_pane_at(group, 15);
	let mut view: Panes<'_, Bag> = Panes::new(&mut store, group, None);

	let found: Vec<u64> = view.scan(Bound::Unbounded, Bound::Unbounded).unwrap().into_keys().collect();

	assert_eq!(found, vec![15], "a group with no group row must still find its stored pane");
}

fn insert_group(engine: &mut PaneEngine<u32, ByDateTime, Tally>, store: &mut dyn StateStore, group: u32, pane: u64) {
	let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
	let mut events = PaneEvents::default();
	events.insert(ms(pane), pane, (pane, 1));
	groups.insert(group, (GroupId::hashed(Hash128(u128::from(group))), events));
	let order: Vec<_> = groups.keys().cloned().collect();
	engine.apply(
		store,
		groups,
		&order,
		None,
		&Tally::default,
		&RowPublisher {
			key: Some(&|_: &u32| Ok(NoKey)),
			finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
			on_empty: OnEmpty::Remove,
			empty: &no_empty,
		},
	)
	.unwrap();
}

fn age_out_queue(store: &mut dyn StateStore) -> Vec<(u64, GroupId)> {
	store.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT, Bound::Unbounded, usize::MAX)
		.unwrap()
		.into_iter()
		.map(|(key, row)| {
			let key = RollingAgeOutKey::from_suffix_bytes(key.as_slice()).expect("an age out key decodes");
			(key.threshold.0, decode::<RollingIndexEntry<u32>>(&row).unwrap().group_id)
		})
		.collect()
}

#[test]
fn an_age_out_pops_every_due_row_and_earliest_moves_to_the_next_live_threshold() {
	// A due row left behind ages its window late; an earliest stuck on a popped row wakes empty passes.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OperatorId(7));
	let mut panes = tally_engine();
	insert_group(&mut panes, &mut host, 1, 1_000);
	insert_group(&mut panes, &mut host, 3, 940);
	insert_group(&mut panes, &mut host, 2, 5_000);
	assert_eq!(age_out_queue(&mut host).len(), 3, "precondition: each group arms one age out row");

	let aged: Emits = panes
		.age_out_due(
			&mut host,
			ms(1_100),
			&RowPublisher {
				key: None,
				finalize: &|_: &u32, _: ByDateTime, t: &Tally| t.finalize(),
				on_empty: OnEmpty::Remove,
				empty: &no_empty,
			},
		)
		.unwrap();

	assert_eq!(aged.len(), 2, "both due windows must age out in one pass");
	let left = age_out_queue(&mut host);
	assert_eq!(left.iter().map(|(_, group)| *group).collect::<Vec<_>>(), vec![GroupId::hashed(Hash128(2))]);
	assert_eq!(panes.earliest_age_out(&mut host).unwrap(), Some(left[0].0));
}
