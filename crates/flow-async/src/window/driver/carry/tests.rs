// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_core::state::timer::TimerKind;
use reifydb_value::factory::time::{at_millis, millis};

use super::*;
use crate::{
	factory::coord::event_coord_at_millis,
	operator::state::{
		seal::coord::Coord,
		tests::{MockStore, RecordedTimer},
	},
	timer::Timer,
	window::{
		accumulator::{AccumulatorOp, invertible::entry_map::EntryMapAccumulator, tests::events},
		coord::ByDateTime,
		engine::config::{TumblingCarryConfig, WindowEngineConfig},
	},
};

const WINDOW: u64 = 60;
const SEAL_SPAN: u64 = 1_000;

type Engine = TumblingCarryEngine<String, ByDateTime, EntryMapAccumulator<u64, f64>, f64, f64>;

fn window_at(start: u64) -> ByDateTime {
	event_coord_at_millis(i64::try_from(start).expect("test window offset fits in i64 milliseconds"))
}

fn seal_key(group: &String, window: ByDateTime) -> EncodedKey {
	EncodedKey::builder().str(group).u64(window.to_order()).build()
}

fn runner() -> CarryRunner<ByDateTime> {
	CarryRunner::new(OperatorId(1), Some(millis(SEAL_SPAN)), None)
}

fn engine() -> Engine {
	Engine::new(TumblingCarryConfig::builder(WindowEngineConfig::builder().build()).seals(true).build())
}

fn seal_timer(window_start: u64) -> Timer {
	Timer {
		due: at_millis(i64::try_from(window_start + SEAL_SPAN + 1).expect("test instant fits in i64")),
		kind: TimerKind::Seal,
		key: EncodedKey::new(Vec::new()),
	}
}

fn feed(
	runner: &mut CarryRunner<ByDateTime>,
	engine: &mut Engine,
	store: &mut MockStore,
	group: &str,
	start: u64,
) -> Vec<WindowResult<String, ByDateTime, f64>> {
	let ws = window_at(start);
	let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
	let span = WindowSpan::for_coord(ws, millis(WINDOW));
	buckets.insert((group.to_string(), span), events([(AccumulatorOp::Add, (ws.to_order(), 1.0))]));
	let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
	runner.apply(
		engine,
		store,
		buckets,
		order,
		seal_key,
		EntryMapAccumulator::<u64, f64>::default,
		|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
			(!v.is_empty()).then(|| v.values().sum::<f64>())
		},
		|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
	)
	.expect("apply")
}

#[test]
fn a_pairs_first_row_arms_the_seal_timer_at_its_window() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());

	feed(&mut runner, &mut engine, &mut store, "P", WINDOW);

	assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(WINDOW))]);
}

#[test]
fn an_apply_that_leaves_the_oldest_due_row_in_place_arms_no_timer() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	feed(&mut runner, &mut engine, &mut store, "P", 0);

	feed(&mut runner, &mut engine, &mut store, "P", WINDOW);
	feed(&mut runner, &mut engine, &mut store, "Q", 2 * WINDOW);

	assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(0))]);
}

#[test]
fn a_late_row_that_opens_an_older_window_moves_the_seal_timer_to_it() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	feed(&mut runner, &mut engine, &mut store, "P", 2 * WINDOW);

	feed(&mut runner, &mut engine, &mut store, "P", 0);

	assert_eq!(
		store.timers(),
		&[
			RecordedTimer::Armed(seal_timer(2 * WINDOW)),
			RecordedTimer::Disarmed(seal_timer(2 * WINDOW)),
			RecordedTimer::Armed(seal_timer(0)),
		]
	);
}

#[test]
fn a_fired_seal_timer_seals_every_due_pair_and_arms_nothing_at_its_instant() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	for pair in 0..5 {
		feed(&mut runner, &mut engine, &mut store, &format!("P{pair}"), 0);
	}
	assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(0))], "precondition: one timer for five pairs");

	runner.on_timer(&mut engine, &mut store, FiredAt::of(&seal_timer(0)), seal_key).expect("timer");

	assert_eq!(
		store.timers(),
		&[RecordedTimer::Armed(seal_timer(0))],
		"all five pairs sealed in one fire, so nothing may be armed again"
	);
	assert_eq!(engine.earliest_seal(&mut store).expect("earliest"), None, "no pair may be left due");
}

#[test]
fn an_apply_on_a_time_window_seals_nothing_itself() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	feed(&mut runner, &mut engine, &mut store, "P", 0);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	feed(&mut runner, &mut engine, &mut store, "P", 9_960);

	assert_eq!(
		engine.earliest_seal(&mut store).unwrap(),
		Some(window_at(0).to_order()),
		"the window below the watermark must stay open until its timer fires"
	);
}

#[test]
fn a_row_for_a_window_below_the_watermark_is_still_dropped_on_apply() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	feed(&mut runner, &mut engine, &mut store, "P", 0);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	let results = feed(&mut runner, &mut engine, &mut store, "P", WINDOW);

	assert!(results.is_empty(), "a dropped row must publish nothing");
	assert_eq!(runner.drops().rows_in_sealed_windows, Some(1));
	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(window_at(0).to_order()));
}

#[test]
fn the_seal_timer_seals_the_windows_an_apply_left_open() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	feed(&mut runner, &mut engine, &mut store, "P", 0);
	let mut store = store.with_flow_watermark(at_millis(10_000));
	feed(&mut runner, &mut engine, &mut store, "P", 9_960);

	runner.on_timer(&mut engine, &mut store, FiredAt::of(&seal_timer(0)), seal_key).expect("timer");

	assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(window_at(9_960).to_order()));
	assert_eq!(
		store.timers(),
		&[RecordedTimer::Armed(seal_timer(0)), RecordedTimer::Armed(seal_timer(9_960))],
		"the timer must move on to the next open window"
	);
}

#[test]
fn a_fired_seal_timer_seals_through_its_own_instant_not_the_flow_watermark() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	feed(&mut runner, &mut engine, &mut store, "P", 0);
	feed(&mut runner, &mut engine, &mut store, "P", WINDOW);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	runner.on_timer(&mut engine, &mut store, FiredAt::of(&seal_timer(0)), seal_key).expect("timer");

	assert_eq!(
		engine.earliest_seal(&mut store).unwrap(),
		Some(window_at(WINDOW).to_order()),
		"the window due later must stay open for its own timer"
	);
}

#[test]
fn a_window_left_by_a_fired_timer_has_the_timer_armed_at_its_instant() {
	let mut store = MockStore::recording_timers();
	let (mut runner, mut engine) = (runner(), engine());
	feed(&mut runner, &mut engine, &mut store, "P", 0);
	feed(&mut runner, &mut engine, &mut store, "P", WINDOW);
	let mut store = store.with_flow_watermark(at_millis(10_000));

	runner.on_timer(&mut engine, &mut store, FiredAt::of(&seal_timer(0)), seal_key).expect("timer");

	assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(0)), RecordedTimer::Armed(seal_timer(WINDOW))]);
}
