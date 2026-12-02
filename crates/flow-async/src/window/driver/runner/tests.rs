// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{interface::catalog::flow::OperatorId, metrics::heap::DropCounts};
use reifydb_value::value::duration::Duration;

use super::WindowRunner;
use crate::window::{coord::ByDateTime, engine::config::WindowEngineConfig};

#[test]
fn the_runner_reports_sealed_and_refused_drops_under_their_own_reasons() {
	let runner = WindowRunner::<ByDateTime>::new(
		OperatorId(1),
		Duration::from_seconds(10).unwrap(),
		None,
		None,
		&WindowEngineConfig::builder().build(),
	);
	runner.sealed_drops.note(3);
	runner.refused.note(5);

	assert_eq!(
		runner.drops(),
		DropCounts {
			rows_in_sealed_windows: Some(3),
			refused_session_rows: Some(5),
			..DropCounts::default()
		}
	);
}

use std::collections::{BTreeMap, HashMap};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{key::operator::state::group::GroupId, metrics::scan::PageRequests, state::timer::TimerKind};
use reifydb_store_operator::actor::resident_flush::flush_now;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	error::ValueError,
	factory::time::{at_millis, millis},
	util::hash::Hash128,
};

use crate::{
	factory::coord::event_coord_at_millis,
	operator::{
		host::TxnHostContext,
		state::{
			seal::ledger::FiredAt,
			tests::{MockStore, RecordedTimer},
		},
	},
	timer::Timer,
	transaction::{FlowTransaction, substrate::tests::persist, tests::FlowTxn},
	window::{
		accumulator::{
			AccumulatorOp,
			tests::{SumAccumulator, events},
		},
		driver::{
			hooks::{WindowEmits, WindowHooks},
			route::Routed,
		},
		engine::{
			WindowReindex,
			tumbling::{TumblingBuckets, TumblingEngine},
		},
		span::WindowSpan,
	},
};

type Engine = TumblingEngine<u32, ByDateTime, SumAccumulator>;

const WINDOW: u64 = 60;

const SEAL_SPAN: u64 = 1_000;

struct SumHooks;

impl WindowHooks for SumHooks {
	type Group = u32;
	type Coord = ByDateTime;
	type Accumulator = SumAccumulator;
	type Row = i64;
	type Out = ();

	fn new_accumulator(&self) -> SumAccumulator {
		SumAccumulator::default()
	}

	fn group_identity(&self, group: &u32) -> (Hash128, EncodedKey) {
		(Hash128(u128::from(*group)), EncodedKey::new(Vec::new()))
	}

	fn build(&self, _group: &u32, _span: WindowSpan<ByDateTime>, value: &i64) -> Option<i64> {
		Some(*value)
	}

	fn emit(&mut self, _emits: WindowEmits<i64>) -> Result<(), ValueError> {
		Ok(())
	}
}

fn pair(due_batch: usize) -> (WindowRunner<ByDateTime>, Engine) {
	let config = WindowEngineConfig::builder().due_batch(due_batch).build();
	let runner = WindowRunner::new(OperatorId(1), millis(WINDOW), None, Some(millis(SEAL_SPAN)), &config);
	(runner, Engine::new(config))
}

fn seal_timer(window_start: u64) -> Timer {
	Timer {
		due: at_millis(i64::try_from(window_start + SEAL_SPAN + 1).expect("test instant fits in i64")),
		kind: TimerKind::Seal,
		key: EncodedKey::new(Vec::new()),
	}
}

fn seal_timers(store: &MockStore) -> Vec<RecordedTimer> {
	store.timers()
		.iter()
		.filter(|recorded| {
			let (RecordedTimer::Armed(timer) | RecordedTimer::Disarmed(timer)) = recorded;
			timer.kind == TimerKind::Seal
		})
		.cloned()
		.collect()
}

fn feed(runner: &mut WindowRunner<ByDateTime>, engine: &mut Engine, store: &mut MockStore, group: u32, start: u64) {
	let ws = event_coord_at_millis(i64::try_from(start).expect("test window offset fits in i64"));
	let span = WindowSpan::for_coord(ws, millis(WINDOW));
	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert((group, span), events([(AccumulatorOp::Add, 1)]));
	let routed = Routed {
		buckets,
		arrival: vec![(group, span)],
		window_max_coord: HashMap::from([((group, span), ws)]),
	};
	runner.apply(engine, store, routed, &mut SumHooks).expect("apply");
}

#[test]
fn a_first_window_arms_the_seal_timer_at_its_instant() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);

	feed(&mut runner, &mut engine, &mut store, 1, WINDOW);

	assert_eq!(seal_timers(&store), vec![RecordedTimer::Armed(seal_timer(WINDOW))]);
}

#[test]
fn an_apply_that_leaves_the_oldest_due_row_in_place_arms_no_timer() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	feed(&mut runner, &mut engine, &mut store, 1, 0);

	feed(&mut runner, &mut engine, &mut store, 1, WINDOW);
	feed(&mut runner, &mut engine, &mut store, 2, 2 * WINDOW);

	assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(0))]);
}

#[test]
fn a_late_row_that_opens_an_older_window_moves_the_seal_timer_to_it() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	feed(&mut runner, &mut engine, &mut store, 1, 2 * WINDOW);

	feed(&mut runner, &mut engine, &mut store, 1, 0);

	assert_eq!(
		seal_timers(&store),
		vec![
			RecordedTimer::Armed(seal_timer(2 * WINDOW)),
			RecordedTimer::Disarmed(seal_timer(2 * WINDOW)),
			RecordedTimer::Armed(seal_timer(0)),
		]
	);
}

#[test]
fn a_fired_seal_timer_seals_every_due_window_and_arms_nothing_at_its_instant() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(2);
	for group in 0..5 {
		feed(&mut runner, &mut engine, &mut store, group, 0);
	}
	assert_eq!(seal_timers(&store), vec![RecordedTimer::Armed(seal_timer(0))], "precondition: one timer");

	runner.on_timer(&mut engine, &mut store, TimerKind::Seal, FiredAt::of(&seal_timer(0))).expect("timer");

	assert_eq!(
		seal_timers(&store),
		vec![RecordedTimer::Armed(seal_timer(0))],
		"all five windows sealed in one fire, so nothing may be armed again"
	);
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), None, "no window may be left due");
}

fn pages_for_a_seal_burst(windows: u32) -> u64 {
	let test_engine = TestEngine::new();
	let (mut runner, mut engine) = pair(256);
	let slot = EncodedKey::new(Vec::new());
	let groups: Vec<u32> = (0..windows).collect();
	let entries: Vec<WindowReindex<'_, u32, ByDateTime>> = groups
		.iter()
		.map(|group| WindowReindex {
			group,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(u128::from(*group)), 0),
			slot_key: &slot,
			prior: None,
			new: Some(0),
		})
		.collect();
	let mut seed = test_engine.flow_txn().deferred();
	engine.reindex_windows(&mut TxnHostContext::new(&mut seed, OperatorId(1)), &entries).expect("reindex");
	persist(&test_engine.inner().operator_state(), &seed.take_pending());
	flush_now(test_engine.inner().operator_state().resident());

	let mut txn = test_engine.flow_txn().deferred();
	let mut host = TxnHostContext::new(&mut txn, OperatorId(1));
	let before = PageRequests::sample();
	let mut fires = 0u32;
	loop {
		runner.on_timer(&mut engine, &mut host, TimerKind::Seal, FiredAt::of(&seal_timer(0))).expect("timer");
		fires += 1;
		assert!(fires <= windows, "a fire must seal at least one window");
		if engine.earliest_seal(&mut host).expect("earliest").is_none() {
			break;
		}
	}
	before.since()
}

#[test]
fn a_seal_burst_on_the_real_store_asks_for_pages_in_line_with_its_windows() {
	let small = pages_for_a_seal_burst(4_096);
	let large = pages_for_a_seal_burst(16_384);

	assert!(large <= small * 4, "4,096 windows asked for {small} pages, 16,384 for {large}");
}
