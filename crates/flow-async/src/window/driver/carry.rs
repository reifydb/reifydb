// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::operator::state::{OperatorState, StateCodec},
};
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	metrics::heap::{DropCounts, HeapSize},
};
use reifydb_value::error::ValueError;

use crate::{
	operator::{
		drops::DropCounter,
		state::seal::{
			domain::SealDomain,
			ledger::{FiredAt, SealLedger},
			rule::is_sealed,
		},
	},
	window::{
		accumulator::WindowAccumulator,
		driver::{
			seal::{rearm_fired, rearming},
			store::WindowStore,
		},
		engine::{
			WindowResult,
			tumbling::TumblingBuckets,
			tumbling_carry::{CarryMeta, TumblingCarryEngine},
		},
		span::{WindowAnchor, WindowSpan},
	},
};

pub struct CarryRunner<C: SealDomain> {
	seal_span: Option<C::SealSpan>,
	idle_forget: Option<C::Span>,
	sealed_drops: DropCounter,
}

impl<C> CarryRunner<C>
where
	C: SealDomain + WindowAnchor + Hash + HeapSize,
{
	pub fn new(operator: OperatorId, seal_span: Option<C::SealSpan>, idle_forget: Option<C::Span>) -> Self {
		Self {
			seal_span,
			idle_forget,
			sealed_drops: DropCounter::new(operator, "mutations targeting sealed windows"),
		}
	}

	pub fn drops(&self) -> DropCounts {
		DropCounts {
			rows_in_sealed_windows: Some(self.sealed_drops.total()),
			..DropCounts::default()
		}
	}

	pub fn apply<G, A, Carry, Output, K, NA, BO, CF>(
		&mut self,
		engine: &mut TumblingCarryEngine<G, C, A, Carry, Output>,
		store: &mut dyn WindowStore,
		mut buckets: TumblingBuckets<G, C, A::Contributions>,
		mut order: Vec<(G, WindowSpan<C>)>,
		row_key: K,
		new_accumulator: NA,
		build_output: BO,
		carry_forward: CF,
	) -> Result<Vec<WindowResult<G, C, Output>>, ValueError>
	where
		G: Clone + Eq + Ord + Hash + Debug + StateCodec,
		A: WindowAccumulator,
		Carry: Clone + Debug + HeapSize,
		Output: Clone + Debug + HeapSize,
		CarryMeta<C, Carry, Output>: OperatorState,
		K: Fn(&G, C) -> EncodedKey,
		NA: Fn() -> A,
		BO: Fn(&G, WindowSpan<C>, &A::Output, Option<&Carry>) -> Option<Output>,
		CF: Fn(&A::Output, Option<&Carry>) -> Option<Carry>,
	{
		let Some(seal_span) = self.seal_span else {
			return engine.apply(
				store,
				buckets,
				&order,
				row_key,
				new_accumulator,
				build_output,
				carry_forward,
			);
		};
		let newest = buckets.keys().map(|(_, span)| span.start).max();
		if let Some(newest) = newest {
			if !C::arms_timer() {
				C::observe(store, newest, seal_span)?;
			}
			if let Some(idle_forget) = self.idle_forget {
				C::observe(store, newest.add_span(idle_forget), seal_span)?;
			}
		}
		let sealed_drops = &self.sealed_drops;
		rearming::<_, C, _>(engine, store, seal_span, |engine, store| {
			let operator_watermark = C::operator_watermark(store)?;
			let first_admitted = C::first_admitted(operator_watermark, seal_span);
			if !C::arms_timer() && first_admitted > C::from_order(0) {
				engine.seal_due(store, first_admitted, &row_key)?;
			}
			let mut dropped = 0u64;
			buckets.retain(|(_, span), events| {
				if is_sealed(span.start, first_admitted) {
					dropped += events.len() as u64;
					false
				} else {
					true
				}
			});
			sealed_drops.note(dropped);
			order.retain(|key| buckets.contains_key(key));
			engine.apply(store, buckets, &order, row_key, new_accumulator, build_output, carry_forward)
		})
	}

	pub fn on_timer<G, A, Carry, Output, K>(
		&mut self,
		engine: &mut TumblingCarryEngine<G, C, A, Carry, Output>,
		store: &mut dyn WindowStore,
		fired: FiredAt,
		row_key: K,
	) -> Result<(), ValueError>
	where
		G: Clone + Eq + Ord + Hash + Debug + StateCodec,
		A: WindowAccumulator,
		Carry: Clone + Debug + HeapSize,
		Output: Clone + Debug + HeapSize,
		CarryMeta<C, Carry, Output>: OperatorState,
		K: Fn(&G, C) -> EncodedKey,
	{
		let Some(seal_span) = self.seal_span else {
			return Ok(());
		};
		if !C::arms_timer() {
			return Ok(());
		}
		SealLedger::advance(store, fired)?;
		let fired_at = C::from_order(fired.at().to_order());
		let first_admitted = C::first_admitted(fired_at, seal_span);
		seal_through(engine, store, first_admitted, seal_span, row_key)
	}
}

fn seal_through<G, C, A, Carry, Output, K>(
	engine: &mut TumblingCarryEngine<G, C, A, Carry, Output>,
	store: &mut dyn WindowStore,
	first_admitted: C,
	seal_span: C::SealSpan,
	row_key: K,
) -> Result<(), ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: SealDomain + WindowAnchor + Hash + HeapSize,
	A: WindowAccumulator,
	Carry: Clone + Debug + HeapSize,
	Output: Clone + Debug + HeapSize,
	CarryMeta<C, Carry, Output>: OperatorState,
	K: Fn(&G, C) -> EncodedKey,
{
	if first_admitted > C::from_order(0) {
		engine.seal_due(store, first_admitted, row_key)?;
	}
	rearm_fired::<_, C>(engine, store, seal_span)
}

#[cfg(test)]
mod tests {
	use std::collections::BTreeMap;

	use reifydb_core::state::timer::TimerKind;
	use reifydb_value::factory::time::{at_millis, millis};

	use super::*;
	use crate::{
		factory::coord::event_coord_at_millis,
		operator::state::{
			mock::{MockStore, RecordedTimer},
			seal::coord::Coord,
		},
		timer::Timer,
		window::{
			accumulator::{AccumulatorOp, invertible::entry_map::EntryMapAccumulator, testkit::events},
			coord::ByDateTime,
			engine::config::{TumblingCarryConfig, WindowEngineConfig},
		},
	};

	type Engine = TumblingCarryEngine<String, ByDateTime, EntryMapAccumulator<u64, f64>, f64, f64>;

	const WINDOW: u64 = 60;
	const SEAL_SPAN: u64 = 1_000;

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
		Engine::new(TumblingCarryConfig::builder(WindowEngineConfig::builder().build()).build())
	}

	fn seal_timer(window_start: u64) -> Timer {
		// The seal instant is the window start plus the seal span plus the one millisecond gate step.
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
		// One row per apply, so each call shows the timers that single row caused.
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
		// The first open window must arm its seal timer, otherwise nothing ever seals it.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = (runner(), engine());

		feed(&mut runner, &mut engine, &mut store, "P", WINDOW);

		assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(WINDOW))]);
	}

	#[test]
	fn an_apply_that_leaves_the_oldest_due_row_in_place_arms_no_timer() {
		// An apply that does not move the oldest due row must touch no timer, otherwise every batch pays a
		// timer call.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = (runner(), engine());
		feed(&mut runner, &mut engine, &mut store, "P", 0);

		feed(&mut runner, &mut engine, &mut store, "P", WINDOW);
		feed(&mut runner, &mut engine, &mut store, "Q", 2 * WINDOW);

		assert_eq!(store.timers(), &[RecordedTimer::Armed(seal_timer(0))]);
	}

	#[test]
	fn a_late_row_that_opens_an_older_window_moves_the_seal_timer_to_it() {
		// The timer must follow the oldest due row back, otherwise the older window seals late and a stale
		// timer stays.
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
		// A fire must take the whole due list, otherwise the leftover arms the same instant and every round
		// re-reads the backlog.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = (runner(), engine());
		for pair in 0..5 {
			feed(&mut runner, &mut engine, &mut store, &format!("P{pair}"), 0);
		}
		assert_eq!(
			store.timers(),
			&[RecordedTimer::Armed(seal_timer(0))],
			"precondition: one timer for five pairs"
		);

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
		// A time window must seal on its timer alone, otherwise every apply pays a read of the due list.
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
		// A row for a window below the watermark must be dropped, otherwise a late row changes a window about
		// to seal.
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
		// The timer must seal what the apply left open, otherwise a window below the watermark never frees its
		// state.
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
		// A fire must seal through its own instant only, otherwise what it seals depends on when the host is
		// asked.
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
		// A window a fire leaves open must get the timer, otherwise it never seals.
		let mut store = MockStore::recording_timers();
		let (mut runner, mut engine) = (runner(), engine());
		feed(&mut runner, &mut engine, &mut store, "P", 0);
		feed(&mut runner, &mut engine, &mut store, "P", WINDOW);
		let mut store = store.with_flow_watermark(at_millis(10_000));

		runner.on_timer(&mut engine, &mut store, FiredAt::of(&seal_timer(0)), seal_key).expect("timer");

		assert_eq!(
			store.timers(),
			&[RecordedTimer::Armed(seal_timer(0)), RecordedTimer::Armed(seal_timer(WINDOW))]
		);
	}
}
