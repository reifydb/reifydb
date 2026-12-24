// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	fmt::Debug,
};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_macro::operator_state;
use reifydb_model::{
	common::OnEmpty, interface::change::BatchPlace, key::operator::state::group::GroupId, metrics::heap::HeapSize,
};
use reifydb_value::{util::hash::Hash128, value::duration::Duration};

use super::{Bag, Lcg, Shape, ms, shapes, span};
use crate::{
	accumulator::{CountedAccumulator, MergeAccumulator, UnmergeAccumulator, WindowAccumulator},
	coord::ByDateTime,
	engine::{
		daba::Merge,
		pane::{PaneEngine, PaneEvents, PaneGroups, PaneSpans, RollingGroup, RollingIndexEntry, RollingPane},
		publish::RowPublisher,
	},
	meta::{NoKey, RollingPublished},
	state::tests::MockStore,
};

#[operator_state]
#[derive(Clone, Debug, Default, PartialEq)]
struct Peak {
	rows: BTreeMap<u64, i64>,
}

impl HeapSize for Peak {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for Peak {
	type Contributions = Vec<(u64, i64)>;
	type Output = i64;

	fn add(&mut self, contributions: &[(u64, i64)]) {
		self.rows.extend(contributions.iter().copied());
	}

	fn remove(&mut self, contributions: &[(u64, i64)]) {
		for (row, _) in contributions {
			self.rows.remove(row);
		}
	}

	fn finalize(&self) -> Option<i64> {
		self.rows.values().max().copied()
	}
}

impl MergeAccumulator for Peak {
	fn merge(&mut self, other: &Self) {
		self.rows.extend(other.rows.iter().map(|(row, value)| (*row, *value)));
	}

	fn compact(&mut self) {
		// Keeps only the peak, so a row removed after a pane was compacted too early must show up as a wrong
		// peak.
		let peak = self.finalize();
		self.rows.retain(|_, value| Some(*value) == peak);
	}
}

#[operator_state]
#[derive(Clone, Debug, Default, PartialEq)]
struct Counts {
	rows: BTreeMap<u64, BTreeMap<i64, i64>>,
}

impl Counts {
	fn shift(&mut self, row: u64, value: i64, by: i64) {
		// Must be additive like every running accumulator, a row that changes pane is briefly held twice.
		let values = self.rows.entry(row).or_default();
		let count = values.entry(value).or_default();
		*count += by;
		if *count == 0 {
			values.remove(&value);
		}
		if values.is_empty() {
			self.rows.remove(&row);
		}
	}

	fn shift_all(&mut self, other: &Self, sign: i64) {
		for (row, values) in &other.rows {
			for (value, count) in values {
				self.shift(*row, *value, sign * count);
			}
		}
	}
}

impl HeapSize for Counts {
	fn heap_size(&self) -> usize {
		0
	}
}

impl WindowAccumulator for Counts {
	type Contributions = Vec<(u64, i64)>;
	type Output = Vec<(u64, i64)>;

	fn add(&mut self, contributions: &[(u64, i64)]) {
		contributions.iter().for_each(|(row, value)| self.shift(*row, *value, 1));
	}

	fn remove(&mut self, contributions: &[(u64, i64)]) {
		contributions.iter().for_each(|(row, value)| self.shift(*row, *value, -1));
	}

	fn finalize(&self) -> Option<Vec<(u64, i64)>> {
		let rows: Vec<(u64, i64)> = self
			.rows
			.iter()
			.flat_map(|(row, values)| {
				values.iter().map(move |(value, count)| {
					assert_eq!(*count, 1, "row {row} must count exactly once");
					(*row, *value)
				})
			})
			.collect();
		(!rows.is_empty()).then_some(rows)
	}
}

impl MergeAccumulator for Counts {
	fn merge(&mut self, other: &Self) {
		self.shift_all(other, 1);
	}
}

impl UnmergeAccumulator for Counts {
	fn unmerge(&mut self, other: &Self) {
		self.shift_all(other, -1);
	}
}

type Side = (u32, u64, i64);

#[derive(Clone, Copy, Debug)]
enum Step {
	Insert(u64, Side),
	Remove(u64, Side),
	Update(u64, Side, Side),
}

type Seen<O> = (HashMap<u32, O>, u64, u64);

struct Rolling<A: WindowAccumulator> {
	engine: PaneEngine<u32, ByDateTime, A>,
	store: MockStore,
	seen: Seen<A::Output>,
}

fn spans(shape: Shape) -> PaneSpans<Duration> {
	PaneSpans {
		size: span(shape.size),
		lag: span(shape.lag),
		drop: span(shape.drop),
		retract: span(shape.immutable.unwrap_or(shape.drop)),
	}
}

impl<A> Rolling<A>
where
	A: WindowAccumulator<Contributions = Vec<(u64, i64)>>,
	RollingPane<CountedAccumulator<A>>: OperatorState,
	RollingIndexEntry<u32>: OperatorState,
	RollingGroup<CountedAccumulator<A>, RollingPublished<NoKey, A::Output>, (u64, i64)>: OperatorState + HeapSize,
	A::Output: Published,
{
	fn over(engine: PaneEngine<u32, ByDateTime, A>) -> Self {
		Self {
			engine,
			store: MockStore::default(),
			seen: (HashMap::new(), 0, 0),
		}
	}

	fn change(&mut self, steps: &[Step], batch: usize, cutoff: Option<u64>) {
		let count = steps.len().div_ceil(batch);
		for (at, steps) in steps.chunks(batch).enumerate() {
			self.store.set_batch_place(BatchPlace {
				continues: at > 0,
				more: at + 1 < count,
			});
			let mut order: Vec<u32> = Vec::new();
			let mut groups: PaneGroups<u32, ByDateTime, (u64, i64)> = BTreeMap::new();
			let mut events = |group: u32, push: &mut dyn FnMut(&mut PaneEvents<ByDateTime, (u64, i64)>)| {
				if !groups.contains_key(&group) {
					order.push(group);
				}
				push(&mut groups
					.entry(group)
					.or_insert_with(|| {
						(GroupId::hashed(Hash128(1_000 + group as u128)), PaneEvents::default())
					})
					.1);
			};
			for step in steps {
				match *step {
					Step::Insert(row, (group, pane, value)) => {
						events(group, &mut |events| events.insert(ms(pane), row, (row, value)))
					}
					Step::Remove(row, (group, pane, value)) => {
						events(group, &mut |events| events.remove(ms(pane), row, (row, value)))
					}
					Step::Update(row, (from, pre, old), (to, post, new)) if from == to => {
						events(from, &mut |events| {
							events.update(
								row,
								(ms(pre), (row, old)),
								(ms(post), (row, new)),
							)
						})
					}
					Step::Update(row, (from, pre, old), (to, post, new)) => {
						events(from, &mut |events| events.leave(ms(pre), row, (row, old)));
						events(to, &mut |events| events.join(ms(post), row, (row, new)));
					}
				}
			}
			let applied = self
				.engine
				.apply(
					&mut self.store,
					groups,
					&order,
					cutoff.map(ms),
					&A::default,
					&RowPublisher {
						key: Some(&|_: &u32| Ok(NoKey)),
						finalize: &|_: &u32, _: ByDateTime, value: &A| value.finalize(),
						on_empty: OnEmpty::Remove,
						empty: &|_| Ok(None),
					},
				)
				.unwrap();
			self.seen.1 += applied.sealed_drops;
			self.seen.2 += applied.immutable_drops;
			for emit in applied.emits {
				match emit.post {
					Some(post) => self.seen.0.insert(emit.group, post.last_value),
					None => self.seen.0.remove(&emit.group),
				};
			}
		}
	}
}

fn history(seed: u64) -> Vec<(Vec<Step>, Option<u64>)> {
	let mut rng = Lcg(seed | 1);
	let (mut base, mut next) = (1_000u64, 0u64);
	let mut live: BTreeMap<u64, Side> = BTreeMap::new();
	let mut cutoff = None;
	(0..60).map(|round| {
		let mut touched = Vec::new();
		let steps = (0..1 + rng.below(24))
			.filter_map(|_| {
				base += rng.below(4) / 3 * rng.below(9) + rng.below(40) / 39 * 45;
				let side = (
					rng.below(3) as u32,
					base.saturating_sub(rng.below(14)),
					rng.below(100) as i64,
				);
				let known: Vec<u64> =
					live.keys().copied().filter(|row| !touched.contains(row)).collect();
				if known.is_empty() || rng.below(2) == 0 {
					next += 1;
					touched.push(next);
					live.insert(next, side);
					return Some(Step::Insert(next, side));
				}
				let back = rng.below(known.len().min(20) as u64) as usize;
				let row = known[known.len() - 1 - back];
				touched.push(row);
				if rng.below(2) == 0 {
					return live.remove(&row).map(|old| Step::Remove(row, old));
				}
				live.insert(row, side).map(|old| Step::Update(row, old, side))
			})
			.collect();
		if round % 9 == 8 {
			cutoff = Some(base.saturating_sub(20));
		}
		(steps, cutoff)
	})
	.collect()
}

fn assert_cuts_change_nothing<A>(name: &str, engine: impl Fn(Shape) -> Option<PaneEngine<u32, ByDateTime, A>>)
where
	A: WindowAccumulator<Contributions = Vec<(u64, i64)>>,
	RollingPane<CountedAccumulator<A>>: OperatorState,
	RollingIndexEntry<u32>: OperatorState,
	RollingGroup<CountedAccumulator<A>, RollingPublished<NoKey, A::Output>, (u64, i64)>: OperatorState + HeapSize,
	A::Output: Published,
{
	// What is late must depend on the change alone, never on where a batch boundary falls inside it.
	let shapes = shapes().into_iter().flat_map(|shape| {
		[0, shape.drop, 30].map(|drop| Shape {
			drop,
			..shape
		})
	});
	let (mut dropped, mut kept) = (0, 0);
	for shape in shapes {
		for batch in [1, 2, 3, 7] {
			for seed in 0..24 {
				let (Some(whole), Some(cut)) = (engine(shape), engine(shape)) else {
					continue;
				};
				let (mut whole, mut cut) = (Rolling::over(whole), Rolling::over(cut));
				for (round, (steps, cutoff)) in history(seed).into_iter().enumerate() {
					whole.change(&steps, usize::MAX, cutoff);
					cut.change(&steps, batch, cutoff);
					assert_eq!(
						cut.seen, whole.seen,
						"{name} batch {batch} seed {seed} round {round} size {} lag {} drop {} \
						 immutable {:?}: {steps:?}",
						shape.size, shape.lag, shape.drop, shape.immutable
					);
				}
				dropped += whole.seen.1 + whole.seen.2;
				kept += whole.seen.0.len();
			}
		}
	}
	assert!(dropped > 1_000 && kept > 100, "late rows and live groups must both occur: {dropped} {kept}");
}

trait Published: Clone + Debug + PartialEq + StateCodec + HeapSize {}

impl<T: Clone + Debug + PartialEq + StateCodec + HeapSize> Published for T {}

#[test]
fn a_running_window_ends_the_same_wherever_a_change_is_cut() {
	assert_cuts_change_nothing::<Counts>("running", |shape| {
		shape.running.then(|| PaneEngine::running(spans(shape)))
	});
}

#[test]
fn a_queued_window_ends_the_same_wherever_a_change_is_cut() {
	assert_cuts_change_nothing::<Bag>("queue", |shape| {
		(!shape.running).then(|| PaneEngine::queue(spans(shape), Merge::of()))
	});
}

#[test]
fn a_queued_window_that_compacts_its_panes_ends_the_same_wherever_a_change_is_cut() {
	assert_cuts_change_nothing::<Peak>("peak", |shape| {
		(!shape.running).then(|| PaneEngine::queue(spans(shape), Merge::of()))
	});
}

#[test]
fn a_row_older_than_drop_is_kept_beside_the_newest_row_of_its_change_and_refused_in_the_next_one() {
	// Both rows of one change arrive together, so only a row of a later change may count as late.
	let shape = Shape {
		size: 5,
		running: true,
		lag: 0,
		drop: 0,
		immutable: None,
	};
	let (newest, older) = (Step::Insert(1, (0, 25, 1)), Step::Insert(2, (0, 21, 1)));
	for batch in [1, 2] {
		let mut rolling = Rolling::<Bag>::over(PaneEngine::running(spans(shape)));
		rolling.change(&[newest, older], batch, None);
		assert_eq!(rolling.seen, (HashMap::from([(0, vec![(1, 1), (2, 1)])]), 0, 0), "batch {batch}");
		rolling.change(&[Step::Insert(3, (0, 24, 1))], batch, None);
		assert_eq!(rolling.seen, (HashMap::from([(0, vec![(1, 1), (2, 1)])]), 1, 0), "batch {batch}");
	}
}

#[test]
fn a_row_held_back_in_a_new_group_stays_held_back_when_the_group_starts_in_the_next_batch() {
	// The refused row was never added, so its later removal must not take another row out of the window.
	let shape = Shape {
		size: 5,
		running: true,
		lag: 0,
		drop: 10,
		immutable: None,
	};
	let change = [Step::Update(1, (0, 90, 1), (0, 110, 1)), Step::Insert(2, (0, 110, 5))];
	for batch in [1, 2] {
		let mut rolling = Rolling::<Counts>::over(PaneEngine::running(spans(shape)));
		rolling.change(&change, batch, Some(100));
		rolling.change(&[Step::Remove(1, (0, 110, 1))], batch, Some(100));
		assert_eq!(rolling.seen.0, HashMap::from([(0, vec![(2, 5)])]), "batch {batch}");
	}
}
