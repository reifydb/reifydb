// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, Mutex};

use reifydb_codec::key::encoded::EncodedKey;
#[cfg(reifydb_assertions)]
use reifydb_core::common::SourceVersion;
#[cfg(reifydb_assertions)]
use reifydb_core::interface::change::Diff;
use reifydb_core::{
	commit::tracker::WriteTracker,
	common::{ChangeVersion, CommitVersion, TimeDomain},
	flow::{
		dag::FlowDag,
		operator::{FlowNode, OperatorDef},
	},
	interface::{
		catalog::{
			flow::{FlowId, OperatorId},
			id::object::{TableId, ViewId},
		},
		change::Change,
		flow::OperatorCapability,
	},
	state::timer::TimerKind,
};
use reifydb_runtime::context::{RuntimeContext, spawner::Spawner};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	factory::time::at_millis,
	value::identity::IdentityId,
};

#[cfg(reifydb_assertions)]
use crate::transaction::{LookupContext, LookupVersions, deferred::DeferredTransaction};
use crate::{
	engine::{
		FlowEngineInner,
		timers::{
			forget_passes_per_dispatch::ForgetPassesPerDispatch,
			seal_slices_per_dispatch::SealSlicesPerDispatch, timers_per_dispatch::TimersPerDispatch,
		},
	},
	operator::{
		HostOperator, OperatorOutput, host::HostContext, metrics::OperatorMetricsRegistry,
		provider::EmptyOperatorProvider,
	},
	timer::{Timer, wheel::TimerWheel},
	transaction::{
		FlowTransaction,
		source_watermark::SourceWatermarks,
		substrate::{FlowSubstrate, tests::persist},
		tests::FlowTxn,
	},
};

const FLOW: FlowId = FlowId(1);
const OPERATOR: OperatorId = OperatorId(1);
const OTHER: OperatorId = OperatorId(2);
const DUE_MS: i64 = 5_000;
const FLOW_WATERMARK_MS: i64 = 10_000;

struct TimerProbe {
	fails: bool,
}

impl HostOperator for TimerProbe {
	fn id(&self) -> OperatorId {
		OPERATOR
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		if self.fails {
			return Err(ValueError(Box::new(Diagnostic {
				code: "TEST_TIMER_HANDLER_FAILED".to_string(),
				message: "the timer handler failed".to_string(),
				..Default::default()
			})));
		}
		Ok(None)
	}
}

fn engine_inner(engine: &TestEngine) -> FlowEngineInner {
	FlowEngineInner::new(
		engine.catalog(),
		engine.executor().routines.clone(),
		RuntimeContext::builder(Spawner::inline()).clock(engine.clock().clone()).build(),
		Arc::new(EmptyOperatorProvider),
		FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		OperatorMetricsRegistry::new(),
	)
}

fn dag() -> FlowDag {
	let mut builder = FlowDag::builder(FLOW);
	builder.add_node(FlowNode::new(
		OPERATOR,
		OperatorDef::SourceTable {
			table: TableId::persistent(1),
			time_domain: TimeDomain::Event,
		},
	));
	builder.build()
}

fn due_timer() -> Timer {
	Timer {
		due: at_millis(DUE_MS),
		kind: TimerKind::Seal,
		key: EncodedKey::new(b"bucket"),
	}
}

fn probe(inner: &mut FlowEngineInner, fails: bool) {
	inner.insert_operator(
		FLOW,
		OPERATOR,
		Box::new(TimerProbe {
			fails,
		}),
	);
}

fn burst_timer(index: usize, kind: TimerKind) -> Timer {
	Timer {
		due: at_millis(DUE_MS),
		kind,
		key: EncodedKey::new(format!("burst{index:08}").as_bytes()),
	}
}

fn dispatch_burst(count: usize, kind: TimerKind) {
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let flow = dag();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	let mut seed = engine.flow_txn().deferred();
	SourceWatermarks::advance(OPERATOR, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	for index in 0..count {
		TimerWheel::arm(OPERATOR, &mut seed, &burst_timer(index, kind)).unwrap();
	}
	let seeded = seed.take_pending();
	let store = engine.inner().operator_state();
	persist(&store, &seeded);

	probe(&mut inner, false);

	let mut txn = engine.flow_txn().deferred();
	let fired = inner
		.dispatch_due_timers(&mut txn, &flow, ChangeVersion::from(CommitVersion(1)), flow.topological_order())
		.unwrap();

	assert_eq!(
		fired as usize,
		count.min(TimersPerDispatch::MAX.timers()),
		"every armed timer under the dispatch budget must fire in one dispatch"
	);
}

#[test]
fn a_burst_of_seal_timers_all_fire_in_one_dispatch() {
	for count in [64usize, 256, 1_024, 4_096, 8_192] {
		dispatch_burst(count, TimerKind::Seal);
	}
}

#[test]
fn a_burst_of_forget_pass_timers_fires_at_most_the_cap_per_dispatch_and_loses_none() {
	// Without the cap one commit runs every due forget pass; without the re-arm a held pass is lost.
	for count in [64usize, 256, 1_024, 4_096, 8_192] {
		dispatch_forget_burst(count);
	}
}

fn dispatch_forget_burst(count: usize) {
	let cap = ForgetPassesPerDispatch::MAX.passes();
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let flow = dag();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	let mut seed = engine.flow_txn().deferred();
	SourceWatermarks::advance(OPERATOR, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	for index in 0..count {
		TimerWheel::arm(OPERATOR, &mut seed, &burst_timer(index, TimerKind::ForgetPass)).unwrap();
	}
	let seeded = seed.take_pending();
	let store = engine.inner().operator_state();
	persist(&store, &seeded);

	let fired: Fired = Arc::default();
	inner.insert_operator(
		FLOW,
		OPERATOR,
		Box::new(RecordingProbe {
			id: OPERATOR,
			fired: fired.clone(),
		}),
	);

	let mut per_dispatch = Vec::new();
	for _ in 0..count.div_ceil(cap) + 2 {
		let mut txn = engine.flow_txn().deferred();
		let dispatched = inner
			.dispatch_due_timers(
				&mut txn,
				&flow,
				ChangeVersion::from(CommitVersion(1)),
				flow.topological_order(),
			)
			.unwrap() as usize;
		persist(&store, &txn.take_pending());
		per_dispatch.push(dispatched);
		if dispatched == 0 {
			break;
		}
	}

	assert_eq!(per_dispatch[0], count.min(cap), "the first dispatch must fire exactly up to the cap");
	assert!(
		per_dispatch.iter().all(|dispatched| *dispatched <= cap),
		"no dispatch may fire more forget passes than the cap: {per_dispatch:?}"
	);
	let mut keys: Vec<Vec<u8>> = fired.lock().unwrap().iter().map(|(_, _, _, key)| key.clone()).collect();
	keys.sort();
	let expected: Vec<Vec<u8>> =
		(0..count).map(|index| burst_timer(index, TimerKind::ForgetPass).key.to_vec()).collect();
	assert_eq!(keys, expected, "every held forget pass must fire exactly once across the dispatches");
}

#[test]
fn an_event_commit_fires_no_forget_pass_and_the_next_ticks_lose_none() {
	// Without the zero event cap a data commit carries forget work; without the re-arm a held pass never fires.
	assert_eq!(
		ForgetPassesPerDispatch::EVENT.passes(),
		0,
		"an event commit must leave every forget pass to the tick that follows it"
	);
	for count in [1usize, 8, 64, 1_024] {
		dispatch_event_then_tick_forget_burst(count);
	}
}

fn dispatch_event_then_tick_forget_burst(count: usize) {
	let cap = ForgetPassesPerDispatch::MAX.passes();
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let flow = dag();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	let mut seed = engine.flow_txn().deferred();
	SourceWatermarks::advance(OPERATOR, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	for index in 0..count {
		TimerWheel::arm(OPERATOR, &mut seed, &burst_timer(index, TimerKind::ForgetPass)).unwrap();
	}
	let seeded = seed.take_pending();
	let store = engine.inner().operator_state();
	persist(&store, &seeded);

	let fired: Fired = Arc::default();
	inner.insert_operator(
		FLOW,
		OPERATOR,
		Box::new(RecordingProbe {
			id: OPERATOR,
			fired: fired.clone(),
		}),
	);

	for _ in 0..3 {
		let mut txn = engine.flow_txn().deferred();
		let dispatched = inner
			.dispatch_event_timers(
				&mut txn,
				&flow,
				ChangeVersion::from(CommitVersion(1)),
				flow.topological_order(),
			)
			.unwrap();
		persist(&store, &txn.take_pending());
		assert_eq!(dispatched, 0, "an event dispatch must fire no forget pass");
	}
	assert!(fired.lock().unwrap().is_empty(), "no forget pass may reach the operator from an event dispatch");
	assert!(
		inner.take_forget_pass_held(),
		"an event dispatch that held a forget pass must say so, or no tick is asked for and the pass waits for the timer"
	);
	assert!(
		!inner.take_forget_pass_held(),
		"taking the held mark must clear it, or every later commit asks for a tick"
	);

	let mut per_dispatch = Vec::new();
	for _ in 0..count.div_ceil(cap) + 2 {
		let mut txn = engine.flow_txn().deferred();
		let dispatched = inner
			.dispatch_due_timers(
				&mut txn,
				&flow,
				ChangeVersion::from(CommitVersion(1)),
				flow.topological_order(),
			)
			.unwrap() as usize;
		persist(&store, &txn.take_pending());
		per_dispatch.push(dispatched);
		if dispatched == 0 {
			break;
		}
	}

	assert_eq!(per_dispatch[0], count.min(cap), "the first tick must fire the held passes up to the tick cap");
	assert!(
		per_dispatch.iter().all(|dispatched| *dispatched <= cap),
		"no tick may fire more forget passes than the tick cap: {per_dispatch:?}"
	);
	let mut keys: Vec<Vec<u8>> = fired.lock().unwrap().iter().map(|(_, _, _, key)| key.clone()).collect();
	keys.sort();
	let expected: Vec<Vec<u8>> =
		(0..count).map(|index| burst_timer(index, TimerKind::ForgetPass).key.to_vec()).collect();
	assert_eq!(keys, expected, "every forget pass held by an event dispatch must fire exactly once on the ticks");
}

#[test]
fn an_event_dispatch_without_a_due_forget_pass_reports_none_held() {
	// Without this every data commit asks for a tick and pays one even when nothing is left to forget.
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let flow = dag();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	let mut seed = engine.flow_txn().deferred();
	SourceWatermarks::advance(OPERATOR, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	for index in 0..8 {
		TimerWheel::arm(OPERATOR, &mut seed, &burst_timer(index, TimerKind::Seal)).unwrap();
	}
	let seeded = seed.take_pending();
	let store = engine.inner().operator_state();
	persist(&store, &seeded);

	let fired: Fired = Arc::default();
	inner.insert_operator(
		FLOW,
		OPERATOR,
		Box::new(RecordingProbe {
			id: OPERATOR,
			fired: fired.clone(),
		}),
	);

	let mut txn = engine.flow_txn().deferred();
	let dispatched = inner
		.dispatch_event_timers(&mut txn, &flow, ChangeVersion::from(CommitVersion(1)), flow.topological_order())
		.unwrap();
	persist(&store, &txn.take_pending());

	assert_eq!(dispatched, 8, "precondition: the seal timers must fire in the event dispatch");
	assert!(!inner.take_forget_pass_held(), "a dispatch that held no forget pass must not ask for a tick");
}

#[test]
fn a_burst_of_seal_slice_timers_fires_at_most_the_cap_per_dispatch_and_loses_none() {
	// Without the cap one commit seals every slice of the hour; without the re-arm a held slice is never sealed.
	for count in [8usize, 64, 1_024, 8_192] {
		dispatch_seal_slice_burst(count);
	}
}

fn dispatch_seal_slice_burst(count: usize) {
	let cap = SealSlicesPerDispatch::MAX.slices();
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let flow = dag();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	let mut seed = engine.flow_txn().deferred();
	SourceWatermarks::advance(OPERATOR, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	for index in 0..count {
		TimerWheel::arm(OPERATOR, &mut seed, &burst_timer(index, TimerKind::SealSlice)).unwrap();
	}
	let seeded = seed.take_pending();
	let store = engine.inner().operator_state();
	persist(&store, &seeded);

	let fired: Fired = Arc::default();
	inner.insert_operator(
		FLOW,
		OPERATOR,
		Box::new(RecordingProbe {
			id: OPERATOR,
			fired: fired.clone(),
		}),
	);

	let mut per_dispatch = Vec::new();
	for _ in 0..count.div_ceil(cap) + 2 {
		let mut txn = engine.flow_txn().deferred();
		let dispatched = inner
			.dispatch_due_timers(
				&mut txn,
				&flow,
				ChangeVersion::from(CommitVersion(1)),
				flow.topological_order(),
			)
			.unwrap() as usize;
		persist(&store, &txn.take_pending());
		per_dispatch.push(dispatched);
		if dispatched == 0 {
			break;
		}
	}

	assert_eq!(per_dispatch[0], count.min(cap), "the first dispatch must seal exactly up to the cap");
	assert!(
		per_dispatch.iter().all(|dispatched| *dispatched <= cap),
		"no dispatch may fire more seal slices than the cap: {per_dispatch:?}"
	);
	let mut keys: Vec<Vec<u8>> = fired.lock().unwrap().iter().map(|(_, _, _, key)| key.clone()).collect();
	keys.sort();
	let expected: Vec<Vec<u8>> =
		(0..count).map(|index| burst_timer(index, TimerKind::SealSlice).key.to_vec()).collect();
	assert_eq!(keys, expected, "every held seal slice must fire exactly once across the dispatches");
}

type Fired = Arc<Mutex<Vec<(OperatorId, i64, TimerKind, Vec<u8>)>>>;

struct RecordingProbe {
	id: OperatorId,
	fired: Fired,
}

impl HostOperator for RecordingProbe {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		self.fired.lock().unwrap().push((self.id, timer.due.to_millis(), timer.kind, timer.key.to_vec()));
		Ok(None)
	}
}

fn dispatch_recorded(timers: &[(OperatorId, Timer)]) -> Vec<(OperatorId, i64, TimerKind, Vec<u8>)> {
	let fired: Fired = Arc::default();
	dispatch_with(timers, |id| {
		Box::new(RecordingProbe {
			id,
			fired: fired.clone(),
		})
	});
	let recorded = fired.lock().unwrap().clone();
	recorded
}

fn dispatch_with(timers: &[(OperatorId, Timer)], probe: impl Fn(OperatorId) -> Box<dyn HostOperator>) {
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let mut builder = FlowDag::builder(FLOW);
	for (id, view) in [(OPERATOR, 1), (OTHER, 2)] {
		builder.add_node(FlowNode::new(
			id,
			OperatorDef::SourceTable {
				table: TableId::persistent(view),
				time_domain: TimeDomain::Event,
			},
		));
	}
	let flow = builder.build();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	let mut seed = engine.flow_txn().deferred();
	for id in [OPERATOR, OTHER] {
		SourceWatermarks::advance(id, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	}
	for (id, timer) in timers {
		TimerWheel::arm(*id, &mut seed, timer).unwrap();
	}
	let seeded = seed.take_pending();
	let store = engine.inner().operator_state();
	persist(&store, &seeded);

	for id in [OPERATOR, OTHER] {
		inner.insert_operator(FLOW, id, probe(id));
	}
	let mut txn = engine.flow_txn().deferred();
	inner.dispatch_due_timers(&mut txn, &flow, ChangeVersion::from(CommitVersion(1)), flow.topological_order())
		.unwrap();
}

type Runs = Arc<Mutex<Vec<(bool, Vec<(OperatorId, i64, TimerKind)>)>>>;

struct BatchingProbe {
	id: OperatorId,
	runs: Runs,
}

impl HostOperator for BatchingProbe {
	fn id(&self) -> OperatorId {
		self.id
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		self.runs.lock().unwrap().push((false, vec![(self.id, timer.due.to_millis(), timer.kind)]));
		Ok(None)
	}

	fn batches_timers(&self) -> bool {
		true
	}

	fn on_timers(
		&mut self,
		_host: &mut dyn HostContext,
		timers: Vec<Timer>,
	) -> Result<Vec<Option<OperatorOutput>>, ValueError> {
		let run = timers.iter().map(|timer| (self.id, timer.due.to_millis(), timer.kind)).collect();
		self.runs.lock().unwrap().push((true, run));
		Ok(timers.iter().map(|_| None).collect())
	}
}

fn timer_at(millis: i64, kind: TimerKind, key: &str) -> Timer {
	Timer {
		due: at_millis(millis),
		kind,
		key: EncodedKey::new(key.as_bytes()),
	}
}

#[test]
fn interleaved_operators_keep_their_timer_order_within_a_dispatch() {
	let fired = dispatch_recorded(&[
		(OPERATOR, timer_at(5_000, TimerKind::Seal, "a")),
		(OTHER, timer_at(5_000, TimerKind::Seal, "b")),
		(OPERATOR, timer_at(6_000, TimerKind::Seal, "c")),
	]);

	assert_eq!(
		fired.iter().map(|(id, due, _, key)| (*id, *due, key.clone())).collect::<Vec<_>>(),
		vec![(OPERATOR, 5_000, b"a".to_vec()), (OTHER, 5_000, b"b".to_vec()), (OPERATOR, 6_000, b"c".to_vec())],
		"timers must fire in (due, operator) order across operators"
	);
}

#[test]
fn a_forget_pass_timer_between_seals_keeps_its_place_in_the_dispatch() {
	let fired = dispatch_recorded(&[
		(OPERATOR, timer_at(5_000, TimerKind::Seal, "a")),
		(OPERATOR, timer_at(5_500, TimerKind::ForgetPass, "")),
		(OPERATOR, timer_at(6_000, TimerKind::Seal, "b")),
	]);

	assert_eq!(
		fired.iter().map(|(_, due, kind, _)| (*due, *kind)).collect::<Vec<_>>(),
		vec![(5_000, TimerKind::Seal), (5_500, TimerKind::ForgetPass), (6_000, TimerKind::Seal)],
		"the forget pass timer must fire between the two seals"
	);
}

#[test]
fn a_batching_operator_gets_each_run_of_its_own_seals_and_nothing_else_in_one_call() {
	let runs: Runs = Arc::default();
	dispatch_with(
		&[
			(OPERATOR, timer_at(5_000, TimerKind::Seal, "a")),
			(OPERATOR, timer_at(5_100, TimerKind::Seal, "b")),
			(OPERATOR, timer_at(5_500, TimerKind::ForgetPass, "")),
			(OPERATOR, timer_at(6_000, TimerKind::Seal, "c")),
			(OTHER, timer_at(6_000, TimerKind::Seal, "d")),
			(OPERATOR, timer_at(7_000, TimerKind::Seal, "e")),
		],
		|id| {
			Box::new(BatchingProbe {
				id,
				runs: runs.clone(),
			})
		},
	);

	assert_eq!(
		runs.lock().unwrap().clone(),
		vec![
			(true, vec![(OPERATOR, 5_000, TimerKind::Seal), (OPERATOR, 5_100, TimerKind::Seal)]),
			(false, vec![(OPERATOR, 5_500, TimerKind::ForgetPass)]),
			(true, vec![(OPERATOR, 6_000, TimerKind::Seal)]),
			(true, vec![(OTHER, 6_000, TimerKind::Seal)]),
			(true, vec![(OPERATOR, 7_000, TimerKind::Seal)]),
		],
		"only consecutive seals of one operator may share a batch, and a forget pass must fire alone"
	);
}

#[test]
fn a_dispatch_that_fails_after_taking_a_timer_leaves_it_discoverable() {
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let flow = dag();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), flow.clone()).unwrap();

	let mut seed = engine.flow_txn().deferred();
	SourceWatermarks::advance(OPERATOR, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	TimerWheel::arm(OPERATOR, &mut seed, &due_timer()).unwrap();
	let seeded = seed.take_pending();
	let store = engine.inner().operator_state();
	persist(&store, &seeded);

	probe(&mut inner, true);
	let mut failing = engine.flow_txn().deferred();
	assert!(
		inner.dispatch_due_timers(
			&mut failing,
			&flow,
			ChangeVersion::from(CommitVersion(1)),
			flow.topological_order()
		)
		.is_err(),
		"the probe must fail the dispatch after take_due has staged its removes"
	);
	drop(failing);

	let mut probe_txn = engine.flow_txn().deferred();
	assert_eq!(
		TimerWheel::earliest(OPERATOR, &mut probe_txn).unwrap(),
		Some(at_millis(DUE_MS)),
		"a failed dispatch must leave the wheel exactly where it found it"
	);
	drop(probe_txn);

	probe(&mut inner, false);
	let mut retry = engine.flow_txn().deferred();
	let fired = inner
		.dispatch_due_timers(&mut retry, &flow, ChangeVersion::from(CommitVersion(1)), flow.topological_order())
		.unwrap();

	assert_eq!(fired, 1, "the timer the failed dispatch never committed must still be due");
}

fn recording_flow(
	engine: &TestEngine,
	inner: &mut FlowEngineInner,
	flow: FlowId,
	operator: OperatorId,
) -> (FlowDag, Fired) {
	let mut builder = FlowDag::builder(flow);
	builder.add_node(FlowNode::new(
		operator,
		OperatorDef::SourceTable {
			table: TableId::persistent(operator.0),
			time_domain: TimeDomain::Event,
		},
	));
	let dag = builder.build();
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), dag.clone()).unwrap();
	let fired: Fired = Arc::default();
	inner.insert_operator(
		flow,
		operator,
		Box::new(RecordingProbe {
			id: operator,
			fired: fired.clone(),
		}),
	);
	let mut seed = engine.flow_txn().deferred();
	SourceWatermarks::advance(operator, &mut seed, at_millis(FLOW_WATERMARK_MS)).unwrap();
	persist(&engine.inner().operator_state(), &seed.take_pending());
	(dag, fired)
}

#[test]
fn a_timer_first_armed_in_this_txn_fires_in_the_same_dispatch() {
	// Without the txn touched wheels a first arm waits for a commit and a later tick to fire.
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let (flow, fired) = recording_flow(&engine, &mut inner, FLOW, OPERATOR);

	let mut txn = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut txn, &due_timer()).unwrap();
	let dispatched = inner
		.dispatch_due_timers(&mut txn, &flow, ChangeVersion::from(CommitVersion(1)), flow.topological_order())
		.unwrap();

	assert_eq!(dispatched, 1);
	assert_eq!(fired.lock().unwrap().len(), 1, "the operator must see the timer armed in this txn");
}

#[test]
fn a_timer_committed_by_an_earlier_txn_fires_in_a_txn_that_armed_nothing() {
	// Taking candidates only from this txn's arms would never fire a timer armed by an earlier commit.
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let (flow, fired) = recording_flow(&engine, &mut inner, FLOW, OPERATOR);
	let mut seed = engine.flow_txn().deferred();
	TimerWheel::arm(OPERATOR, &mut seed, &due_timer()).unwrap();
	persist(&engine.inner().operator_state(), &seed.take_pending());

	let mut txn = engine.flow_txn().deferred();
	let dispatched = inner
		.dispatch_due_timers(&mut txn, &flow, ChangeVersion::from(CommitVersion(1)), flow.topological_order())
		.unwrap();

	assert_eq!(dispatched, 1);
	assert_eq!(fired.lock().unwrap().clone(), vec![(OPERATOR, DUE_MS, TimerKind::Seal, b"bucket".to_vec())]);
}

#[test]
fn a_foreign_arm_fires_in_the_owner_flows_next_dispatch_and_never_in_the_arming_flow() {
	// Dispatching every touched wheel regardless of flow would run another flow's operator in this flow's tick.
	let engine = TestEngine::new();
	let mut inner = engine_inner(&engine);
	let other_flow = FlowId(2);
	let (flow, mine) = recording_flow(&engine, &mut inner, FLOW, OPERATOR);
	let (owner, theirs) = recording_flow(&engine, &mut inner, other_flow, OTHER);

	let mut txn = engine.flow_txn().deferred();
	TimerWheel::arm(OTHER, &mut txn, &due_timer()).unwrap();
	let dispatched = inner
		.dispatch_due_timers(&mut txn, &flow, ChangeVersion::from(CommitVersion(1)), flow.topological_order())
		.unwrap();
	assert_eq!(dispatched, 0, "the arming flow does not own the operator");
	assert!(mine.lock().unwrap().is_empty());
	assert!(theirs.lock().unwrap().is_empty(), "the owner runs only in its own dispatch");
	persist(&engine.inner().operator_state(), &txn.take_pending());

	let mut next = engine.flow_txn().deferred();
	let dispatched = inner
		.dispatch_due_timers(
			&mut next,
			&owner,
			ChangeVersion::from(CommitVersion(2)),
			owner.topological_order(),
		)
		.unwrap();

	assert_eq!(dispatched, 1);
	assert_eq!(theirs.lock().unwrap().len(), 1, "the owner flow must fire the committed foreign arm");
}

#[cfg(reifydb_assertions)]
struct NoVersions;

#[cfg(reifydb_assertions)]
impl LookupVersions for NoVersions {
	fn view_version(&self, _view: ViewId, _source: SourceVersion) -> Option<CommitVersion> {
		None
	}

	fn view_commit_through(&self, _view: ViewId, _commit: CommitVersion) -> Option<CommitVersion> {
		None
	}
}

#[cfg(reifydb_assertions)]
fn with_lookup_floor(engine: &TestEngine, lookup_floor: u64) -> (FlowEngineInner, DeferredTransaction) {
	let mut inner = engine_inner(engine);
	let mut registering = engine.begin_query(IdentityId::system()).unwrap();
	inner.register_flow_dag(&mut Transaction::Query(&mut registering), FlowDag::builder(FLOW).build()).unwrap();
	let mut txn = engine.flow_txn().deferred();
	txn.lookup = Some(LookupContext {
		versions: Arc::new(NoVersions),
		floor: CommitVersion(lookup_floor),
	});
	(inner, txn)
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "below its lookup lease floor")]
fn a_tick_below_the_lookup_floor_fails_at_the_engine() {
	let engine = TestEngine::new();
	let (mut inner, mut txn) = with_lookup_floor(&engine, 9);
	inner.process_tick(&mut txn, FLOW, CommitVersion(8)).unwrap();
}

#[cfg(reifydb_assertions)]
#[test]
fn a_tick_exactly_at_the_lookup_floor_passes() {
	let engine = TestEngine::new();
	let (mut inner, mut txn) = with_lookup_floor(&engine, 9);
	inner.process_tick(&mut txn, FLOW, CommitVersion(9)).unwrap();
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "below its lookup lease floor")]
fn a_change_below_the_lookup_floor_fails_at_the_engine() {
	let engine = TestEngine::new();
	let (mut inner, mut txn) = with_lookup_floor(&engine, 9);
	let change = Change::from_flow(
		OPERATOR,
		ChangeVersion::from(CommitVersion(8)),
		Vec::<Diff>::new(),
		at_millis(DUE_MS),
	);
	inner.process(&mut txn, vec![change], FLOW).unwrap();
}
