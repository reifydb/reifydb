// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{group::GroupId, mask::KeyspaceMask},
	state::timer::StateStore,
};
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::{
	accumulator::{
		AccumulatorOp,
		tests::{SumAccumulator, events},
	},
	coord::{ByU8, SlotSpan},
	driver::{
		hooks::{WindowEmits, WindowHooks},
		route::Routed,
		runner::WindowRunner,
	},
	engine::{config::WindowEngineConfig, tumbling::TumblingEngine},
	span::WindowSpan,
	state::tests::MockStore,
};

const SIZE: u64 = 10;
const SEAL_SPAN: u64 = 20;
const GROUP: u32 = 1;

type Engine = TumblingEngine<u32, ByU8, SumAccumulator>;

#[derive(Default)]
struct Hooks {
	published: usize,
}

impl WindowHooks for Hooks {
	type Group = u32;
	type Coord = ByU8;
	type Accumulator = SumAccumulator;
	type Row = i64;
	type Out = ();

	fn new_accumulator(&self) -> SumAccumulator {
		SumAccumulator::default()
	}

	fn group_identity(&self, group: &u32) -> (Hash128, EncodedKey) {
		(Hash128(u128::from(*group)), EncodedKey::new(Vec::new()))
	}

	fn build(&self, _group: &u32, _span: WindowSpan<ByU8>, value: &i64) -> Option<i64> {
		Some(*value)
	}

	fn emit(&mut self, emits: WindowEmits<i64>) -> Result<(), ValueError> {
		self.published += emits.inserts.len() + emits.updates.len() + emits.removes.len();
		Ok(())
	}
}

struct Slots {
	runner: WindowRunner<ByU8>,
	engine: Engine,
	store: MockStore,
}

impl Slots {
	fn new(slide: Option<u64>) -> Self {
		let config = WindowEngineConfig::builder().build();
		let slide = slide.map(SlotSpan::of);
		let seal_span = Some(SlotSpan::of(SEAL_SPAN));
		Self {
			runner: WindowRunner::new(OperatorId(1), SlotSpan::of(SIZE), slide, seal_span, &config),
			engine: Engine::new(config),
			store: MockStore::default(),
		}
	}

	fn apply(&mut self, slots: &[u64]) -> usize {
		let mut routed = Routed {
			buckets: BTreeMap::new(),
			arrival: Vec::new(),
			window_max_coord: HashMap::new(),
		};
		for slot in slots {
			let window = (GROUP, WindowSpan::for_coord(ByU8(*slot), SlotSpan::of(SIZE)));
			routed.buckets.insert(window, events([(AccumulatorOp::Add, 1)]));
			routed.arrival.push(window);
			routed.window_max_coord.insert(window, ByU8(*slot));
		}
		let mut hooks = Hooks::default();
		self.runner.apply(&mut self.engine, &mut self.store, routed, &mut hooks).expect("apply");
		hooks.published
	}

	fn close(&mut self, newest: u64) {
		self.runner.close_change(&mut self.engine, &mut self.store, ByU8(newest)).expect("close");
	}

	fn open(&mut self, start: u64) -> bool {
		let id = GroupId::window(Hash128(u128::from(GROUP)), start);
		!self.store
			.group_sweep(&[id], usize::MAX, KeyspaceMask::data())
			.expect("the sweep reads")
			.rows
			.is_empty()
	}
}

#[test]
fn an_apply_over_slots_judges_and_closes_nothing_by_its_own_newest_slot() {
	// Without this the newest slot of a call drops the rows and closes the windows of the same change.
	let mut slots = Slots::new(None);

	assert_eq!(slots.apply(&[5, 100]), 2);
	assert_eq!(slots.apply(&[7]), 1, "a later batch of the change must still find the window open");

	assert!(slots.open(0) && slots.open(100));
	assert_eq!(slots.runner.drops().rows_in_sealed_windows, Some(0));
}

#[test]
fn the_end_of_a_change_closes_the_windows_it_opened_below_its_newest_slot() {
	// A window opened and passed by one change gets no later visit, so it must be freed here or never.
	let mut slots = Slots::new(None);
	slots.apply(&[5, 79, 80, 100]);

	slots.close(100);

	assert!(!slots.open(0) && !slots.open(70), "both windows end below the drop");
	assert!(slots.open(80) && slots.open(100), "slot 80 is exactly the first one still admitted");
	assert_eq!(slots.apply(&[79, 85]), 1, "only the open window takes a late row");
	assert_eq!(slots.runner.drops().rows_in_sealed_windows, Some(1));
}

#[test]
fn the_newest_window_of_a_change_moves_the_seal_and_not_its_newest_slot() {
	// The seal span counts from window starts, so slot 109 must close no more than slot 100 does.
	let mut slots = Slots::new(None);
	slots.apply(&[85, 109]);

	slots.close(109);

	assert!(slots.open(80));
}

#[test]
fn a_sliding_window_seals_by_the_start_of_its_newest_window() {
	// By the window size the seal would lag behind by up to one size and keep windows that must close.
	let mut slots = Slots::new(Some(5));
	slots.apply(&[80, 109]);

	slots.close(109);

	assert!(!slots.open(80), "the newest sliding window starts at 105, so windows below 85 are closed");
}
