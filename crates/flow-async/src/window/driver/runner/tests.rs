// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{interface::catalog::flow::OperatorId, metrics::heap::DropCounts};
use reifydb_value::value::duration::Duration;

use super::WindowRunner;
use crate::window::{coord::ByDateTime, engine::config::WindowEngineConfig};

const WINDOW: u64 = 60;
const SEAL_SPAN: u64 = 1_000;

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

use std::{
	collections::{BTreeMap, HashMap},
	ops::Bound,
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	key::operator::state::{KeyspaceId, group::GroupId, mask::KeyspaceMask},
	metrics::scan::PageRequests,
	state::{
		operator_queue::OperatorQueueAccess,
		timer::{StateStore, TimerKind},
	},
};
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
			seal::{coord::Coord, ledger::FiredAt},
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

#[derive(Default)]
struct SumHooks {
	published: usize,
}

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

	fn emit(&mut self, emits: WindowEmits<i64>) -> Result<(), ValueError> {
		self.published += emits.inserts.len() + emits.updates.len() + emits.removes.len();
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

fn window_order(start: u64) -> u64 {
	event_coord_at_millis(i64::try_from(start).expect("test window offset fits in i64")).to_order()
}

fn other_timers(store: &MockStore) -> Vec<TimerKind> {
	store.timers()
		.iter()
		.map(|recorded| {
			let (RecordedTimer::Armed(timer) | RecordedTimer::Disarmed(timer)) = recorded;
			timer.kind
		})
		.filter(|kind| *kind != TimerKind::Seal)
		.collect()
}

fn held(store: &mut MockStore, group: u32, starts: impl Iterator<Item = u64>) -> (usize, usize) {
	let mut rows = 0;
	let mut mappings = 0;
	for start in starts {
		let id = GroupId::window(Hash128(u128::from(group)), window_order(start));
		rows += store.group_sweep(&[id], usize::MAX, KeyspaceMask::data()).expect("the sweep reads").rows.len();
		mappings += usize::from(store.contains_row_mapping(id));
	}
	(rows, mappings)
}

fn feed(
	runner: &mut WindowRunner<ByDateTime>,
	engine: &mut Engine,
	store: &mut MockStore,
	group: u32,
	start: u64,
) -> usize {
	let ws = event_coord_at_millis(i64::try_from(start).expect("test window offset fits in i64"));
	let span = WindowSpan::for_coord(ws, millis(WINDOW));
	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	buckets.insert((group, span), events([(AccumulatorOp::Add, 1)]));
	let routed = Routed {
		buckets,
		arrival: vec![(group, span)],
		window_max_coord: HashMap::from([((group, span), ws)]),
	};
	let mut hooks = SumHooks::default();
	runner.apply(engine, store, routed, &mut hooks).expect("apply");
	hooks.published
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

#[test]
fn a_window_that_nothing_seals_gets_no_seal_index_row_and_no_timer() {
	// Without this a plain or carry view with no seal span writes one seal index row per window that no one
	// removes.
	let mut store = MockStore::recording_timers();
	let config = WindowEngineConfig::builder().build();
	let mut runner = WindowRunner::new(OperatorId(1), millis(WINDOW), None, None, &config);
	let mut engine = Engine::new(config);

	for start in [0, WINDOW, 2 * WINDOW] {
		for group in [1, 2] {
			assert_eq!(
				feed(&mut runner, &mut engine, &mut store, group, start),
				1,
				"precondition: every window must publish"
			);
		}
	}

	let listed = store
		.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, Bound::Unbounded, usize::MAX)
		.expect("the due rows read")
		.len();
	assert_eq!(listed, 0, "a window nothing ever seals must not be listed in the seal index");
	assert!(store.timers().is_empty(), "a runner with no seal span must arm no timer");
	assert_eq!(
		held(&mut store, 1, [0, WINDOW, 2 * WINDOW].into_iter()).0,
		3,
		"the window rows must still be stored"
	);
}

#[test]
fn a_window_that_seals_is_listed_in_the_seal_index_when_it_opens() {
	// Without this the never-sealing skip also drops the index rows of windows that do seal, so they never close.
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);

	feed(&mut runner, &mut engine, &mut store, 1, 0);
	feed(&mut runner, &mut engine, &mut store, 1, WINDOW);

	let listed = store
		.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL, Bound::Unbounded, usize::MAX)
		.expect("the due rows read")
		.len();
	assert_eq!(listed, 2, "every opened window of a sealing runner must be listed");
}

#[test]
fn an_apply_on_a_time_window_seals_nothing_itself() {
	// Without this an apply seals inline and a window closes before its own timer fires.
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	feed(&mut runner, &mut engine, &mut store, 1, 0);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	feed(&mut runner, &mut engine, &mut store, 1, 9_960);

	assert_eq!(
		engine.earliest_seal(&mut store).expect("earliest"),
		Some(window_order(0)),
		"the window below the watermark must stay open until its timer fires"
	);
}

#[test]
fn a_row_for_a_window_below_the_watermark_is_still_dropped_on_apply() {
	// Without this a row lands in a window the watermark already passed and republishes a closed row.
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	feed(&mut runner, &mut engine, &mut store, 1, 0);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	let published = feed(&mut runner, &mut engine, &mut store, 1, WINDOW);

	assert_eq!(published, 0, "a dropped row must publish nothing");
	assert_eq!(runner.drops().rows_in_sealed_windows, Some(1));
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(window_order(0)));
}

#[test]
fn the_seal_timer_seals_the_windows_an_apply_left_open() {
	// Without this a window an apply left open below the watermark is never sealed.
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	feed(&mut runner, &mut engine, &mut store, 1, 0);
	let mut store = store.with_flow_watermark(at_millis(10_000));
	feed(&mut runner, &mut engine, &mut store, 1, 9_960);

	runner.on_timer(&mut engine, &mut store, TimerKind::Seal, FiredAt::of(&seal_timer(0))).expect("timer");

	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), Some(window_order(9_960)));
	assert_eq!(
		seal_timers(&store),
		vec![RecordedTimer::Armed(seal_timer(0)), RecordedTimer::Armed(seal_timer(9_960))],
		"the timer must move on to the next open window"
	);
	assert_eq!(other_timers(&store), vec![TimerKind::ForgetPass], "the seal must arm one forget pass");
}

#[test]
fn a_fired_seal_timer_seals_through_its_own_instant_not_the_flow_watermark() {
	// Without this one fire seals every window below the flow watermark, also those due later.
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	feed(&mut runner, &mut engine, &mut store, 1, 0);
	feed(&mut runner, &mut engine, &mut store, 1, WINDOW);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	runner.on_timer(&mut engine, &mut store, TimerKind::Seal, FiredAt::of(&seal_timer(0))).expect("timer");

	assert_eq!(
		engine.earliest_seal(&mut store).expect("earliest"),
		Some(window_order(WINDOW)),
		"the window due later must stay open for its own timer"
	);
}

#[test]
fn a_window_left_by_a_fired_timer_has_the_timer_armed_at_its_instant() {
	// Without this the window a fire left open has no timer and never seals.
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	feed(&mut runner, &mut engine, &mut store, 1, 0);
	feed(&mut runner, &mut engine, &mut store, 1, WINDOW);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	runner.on_timer(&mut engine, &mut store, TimerKind::Seal, FiredAt::of(&seal_timer(0))).expect("timer");

	assert_eq!(
		seal_timers(&store),
		vec![RecordedTimer::Armed(seal_timer(0)), RecordedTimer::Armed(seal_timer(WINDOW))]
	);
	assert_eq!(other_timers(&store), vec![TimerKind::ForgetPass], "the seal must arm one forget pass");
}

#[test]
fn a_window_folded_by_a_seal_takes_no_further_events() {
	// Without this a late row recreates the rows of a window the seal and the forget pass already freed.
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = pair(256);
	for window in 0..10 {
		feed(&mut runner, &mut engine, &mut store, 1, window * WINDOW);
	}
	runner.on_timer(&mut engine, &mut store, TimerKind::Seal, FiredAt::of(&seal_timer(4 * WINDOW))).expect("timer");
	let forget_pass = store
		.timers()
		.iter()
		.find_map(|recorded| match recorded {
			RecordedTimer::Armed(timer) if timer.kind == TimerKind::ForgetPass => Some(timer.clone()),
			_ => None,
		})
		.expect("the seal arms a forget pass");
	runner.on_timer(&mut engine, &mut store, TimerKind::ForgetPass, FiredAt::of(&forget_pass)).expect("timer");
	let before = held(&mut store, 1, (0..10).map(|window| window * WINDOW));
	assert_eq!(before, (5, 0), "precondition: the five windows below the fired instant are freed");

	let published = feed(&mut runner, &mut engine, &mut store, 1, 2 * WINDOW);

	assert_eq!(published, 0, "a folded window must not publish again");
	assert_eq!(runner.drops().rows_in_sealed_windows, Some(1));
	assert_eq!(
		held(&mut store, 1, (0..10).map(|window| window * WINDOW)),
		before,
		"a late event for a folded window must not recreate its rows"
	);
}

fn pages_for_a_seal_burst(windows: u32) -> u64 {
	let test_engine = TestEngine::new();
	let (mut runner, mut engine) = pair(256);
	let groups: Vec<u32> = (0..windows).collect();
	let entries: Vec<WindowReindex<'_, u32, ByDateTime>> = groups
		.iter()
		.map(|group| WindowReindex {
			group,
			window_start: event_coord_at_millis(0),
			id: GroupId::window(Hash128(u128::from(*group)), 0),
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
