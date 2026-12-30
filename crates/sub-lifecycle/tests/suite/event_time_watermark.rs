// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::lifecycle::registry::LifecycleRegistry;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	interface::catalog::{id::object::TableId, object::ObjectId},
	lifecycle::{
		class::{Floor, LifecycleClass},
		metrics::LifecycleMetrics,
		progress::Progress,
		task::LifecycleTask,
	},
};
use reifydb_sub_api::subsystem::SubsystemFactory;
use reifydb_sub_lifecycle::{
	expire::{
		evictor::ExpireTask,
		watermark::{EventTimeHook, EventTimeWatermarks},
	},
	factory::LifecycleSubsystemFactory,
	plane::LifecyclePlane,
};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::{interceptor::interceptors::Interceptors, transaction::Transaction};
use reifydb_value::value::{datetime::DateTime, duration::Duration};

const EVENT_TABLE: &str = "CREATE TABLE test::t { id: int32, ts: datetime } WITH { time: event(ts) }";

fn seconds(secs: i64) -> DateTime {
	DateTime::from_nanos(secs * 1_000_000_000)
}

fn hooked(declaration: &str) -> (TestEngine, EventTimeWatermarks) {
	let t = TestEngine::new();
	let watermarks = EventTimeWatermarks::default();
	let hook = watermarks.clone();
	t.add_interceptor_factory(Arc::new(move |interceptors: &mut Interceptors| {
		interceptors.post_commit.add(Arc::new(EventTimeHook::new(hook.clone())));
	}));
	t.admin("CREATE NAMESPACE test");
	t.admin(declaration);
	(t, watermarks)
}

fn table(t: &TestEngine) -> ObjectId {
	let catalog = t.inner().catalog();
	let mut query = t.inner().begin_query(TestEngine::identity()).expect("a query transaction begins");
	let mut txn = Transaction::Query(&mut query);
	let namespace = catalog
		.find_namespace_by_name(&mut txn, "test")
		.expect("namespace lookup")
		.expect("namespace test exists");
	ObjectId::table(
		catalog.find_table_by_name(&mut txn, namespace.id(), "t")
			.expect("table lookup")
			.expect("the table exists")
			.id,
	)
}

fn cold(engine: &StandardEngine, object: ObjectId) -> Option<DateTime> {
	let restarted = EventTimeWatermarks::default();
	restarted.hydrate(engine).expect("a saved watermark hydrates");
	restarted.get(object)
}

#[test]
fn an_event_insert_sets_the_watermark_to_the_newest_time_in_the_batch() {
	// The newest row is first, so a hook that keeps the last row instead of the max lowers the floor.
	let (t, watermarks) = hooked(EVENT_TABLE);
	t.command("INSERT test::t [{ id: 1, ts: '1970-01-01T00:00:09Z' }, { id: 2, ts: '1970-01-01T00:00:05Z' }]");

	assert_eq!(watermarks.get(table(&t)), Some(seconds(9)));
}

#[test]
fn an_older_insert_never_lowers_the_watermark() {
	// A late row lowering the watermark would bring back rows the floor already passed.
	let (t, watermarks) = hooked(EVENT_TABLE);
	t.command("INSERT test::t [{ id: 1, ts: '1970-01-01T00:00:09Z' }]");
	t.command("INSERT test::t [{ id: 2, ts: '1970-01-01T00:00:05Z' }]");

	assert_eq!(watermarks.get(table(&t)), Some(seconds(9)));
}

#[test]
fn a_processing_table_never_enters_the_map() {
	// A processing table in the map would age by its rows' time instead of the wall clock.
	let (t, watermarks) = hooked("CREATE TABLE test::t { id: int32 } WITH { time: processing }");
	t.command("INSERT test::t [{ id: 1 }]");

	assert_eq!(watermarks.get(table(&t)), None);
}

#[test]
fn a_tick_save_then_a_cold_hydrate_gives_the_same_watermark() {
	// Without the tick save a restart forgets the watermark and event-time rows stop expiring.
	let (t, watermarks) = hooked(EVENT_TABLE);
	let engine = t.inner().clone();
	let mut task = ExpireTask::silent(
		engine.clone(),
		LifecyclePlane::for_engine(&engine, LifecycleMetrics::new()),
		watermarks.clone(),
	);
	t.command("INSERT test::t [{ id: 1, ts: '1970-01-01T00:00:09Z' }]");
	assert_eq!(cold(&engine, table(&t)), None, "precondition: nothing is saved before the tick");

	task.run_slice();

	assert_eq!(cold(&engine, table(&t)), Some(seconds(9)));
}

#[test]
fn hydrate_never_lowers_a_live_watermark() {
	// A start-up commit reaches the map before hydrate, so an older saved value must not overwrite it.
	let t = TestEngine::new();
	let engine = t.inner().clone();
	let object = ObjectId::table(TableId::persistent(7));
	let saved = EventTimeWatermarks::default();
	saved.advance(object, seconds(5));
	saved.persist(&engine).expect("the watermark saves");
	assert_eq!(cold(&engine, object), Some(seconds(5)), "precondition: the older value is saved");

	let live = EventTimeWatermarks::default();
	live.advance(object, seconds(9));
	live.hydrate(&engine).expect("a saved watermark hydrates");

	assert_eq!(live.get(object), Some(seconds(9)));
}

#[test]
fn a_clean_shutdown_saves_what_the_last_tick_did_not() {
	// The start-up gate holds the tick back, so only the shutdown save can keep this advance across a restart.
	let t = TestEngine::new();
	let engine: StandardEngine = t.inner().clone();
	let ioc = engine
		.ioc()
		.clone()
		.register(engine.clone())
		.register(LifecycleRegistry::new())
		.register(LifecycleMetrics::new());
	let lifecycle = Box::new(LifecycleSubsystemFactory).create(&ioc).expect("the lifecycle subsystem starts");
	t.admin("CREATE NAMESPACE test");
	t.admin(EVENT_TABLE);
	t.command("INSERT test::t [{ id: 1, ts: '1970-01-01T00:00:09Z' }]");

	lifecycle.shutdown().expect("the lifecycle subsystem stops");

	assert_eq!(cold(&engine, table(&t)), Some(seconds(9)));
}

fn rows(t: &TestEngine, rql: &str) -> usize {
	TestEngine::row_count(&t.query(rql))
}

fn run_to_exhaustion(task: &mut ExpireTask) {
	for _ in 0..64 {
		if task.run_slice() == Progress::Exhausted {
			return;
		}
	}
	panic!("the expire task did not exhaust within 64 slices");
}

#[test]
fn an_event_object_with_no_watermark_is_skipped_not_cut_by_the_wall_clock() {
	// With no watermark the wall clock would stand in and cut rows early, which the crash gap promises never
	// happens.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::e { id: int32, ts: datetime } WITH { time: event(ts), row: { ttl: 1s } }");
	t.admin("CREATE TABLE test::p { id: int32 } WITH { time: processing, row: { ttl: 1s } }");
	t.command("INSERT test::e [{ id: 1, ts: '1970-01-01T00:00:01Z' }]");
	t.command("INSERT test::p [{ id: 1 }]");
	t.mock_clock().advance_secs(3600);
	let engine = t.inner().clone();
	let mut task = ExpireTask::silent(
		engine.clone(),
		LifecyclePlane::for_engine(&engine, LifecycleMetrics::new()),
		EventTimeWatermarks::default(),
	);

	run_to_exhaustion(&mut task);

	assert_eq!(rows(&t, "from test::p"), 0, "precondition: the tick ran and cut the processing row");
	assert_eq!(rows(&t, "from test::e"), 1);
}

#[test]
fn a_quiet_event_object_does_not_hold_back_the_class_floor() {
	// An event floor sits in its own time domain; taking it as the class minimum freezes the reported floor in the
	// past.
	let (t, watermarks) =
		hooked("CREATE TABLE test::t { id: int32, ts: datetime } WITH { time: event(ts), row: { ttl: 2h } }");
	t.admin("CREATE TABLE test::p { id: int32 } WITH { time: processing, row: { ttl: 1s } }");
	t.command("INSERT test::t [{ id: 1, ts: '1970-01-01T00:00:05Z' }]");
	t.command("INSERT test::p [{ id: 1 }]");
	t.mock_clock().advance_secs(3600);
	let engine = t.inner().clone();
	let plane = LifecyclePlane::for_engine(&engine, LifecycleMetrics::new());
	let mut task = ExpireTask::silent(engine.clone(), plane.clone(), watermarks);
	let now = t.mock_clock().now();

	run_to_exhaustion(&mut task);

	let processing_floor = now
		.checked_sub(Duration::from_seconds_const(1))
		.and_then(|floor| floor.checked_add(Duration::from_nanoseconds_const(1)))
		.expect("the processing floor is in range");
	assert_eq!(
		plane.snapshot(LifecycleClass::RowTtl).floor_version,
		Floor::Instant(processing_floor).monotonic_key()
	);
}
