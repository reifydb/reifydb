// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::object::ObjectId;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::{
	change::{EventTimeAdvance, RowChange},
	interceptor::{interceptors::Interceptors, transaction::post_commit},
};
use reifydb_value::{
	params,
	value::{Value, datetime::DateTime},
};

#[derive(Clone, Default)]
struct RecordedAdvances(Arc<Mutex<Vec<EventTimeAdvance>>>);

impl RecordedAdvances {
	fn install(&self, t: &TestEngine) {
		let sink = self.0.clone();
		t.add_interceptor_factory(Arc::new(move |interceptors: &mut Interceptors| {
			let sink = sink.clone();
			interceptors.post_commit.add(Arc::new(post_commit(move |ctx| {
				sink.lock().extend(ctx.row_changes.iter().filter_map(|change| match change {
					RowChange::EventTime(advance) => Some(*advance),
					_ => None,
				}));
				Ok(())
			})));
		}));
	}

	fn take(&self) -> Vec<(&'static str, DateTime)> {
		self.0.lock()
			.drain(..)
			.map(|advance| {
				let kind = match advance.object {
					ObjectId::Table(_) => "table",
					ObjectId::Series(_) => "series",
					ObjectId::RingBuffer(_) => "ringbuffer",
					other => panic!("an event time advance for an unexpected object {other:?}"),
				};
				(kind, advance.newest)
			})
			.collect()
	}
}

fn engine(declaration: &str) -> (TestEngine, RecordedAdvances) {
	let t = TestEngine::new();
	let recorded = RecordedAdvances::default();
	recorded.install(&t);
	t.admin("CREATE NAMESPACE test");
	t.admin(declaration);
	recorded.take();
	(t, recorded)
}

fn second(seconds: i64) -> DateTime {
	DateTime::from_millis(seconds * 1_000)
}

#[test]
fn an_event_time_table_insert_reports_its_newest_time_not_its_last() {
	// The rows arrive out of order, so a last-row watermark would sit at 7s and keep rows the 9s row already
	// passed.
	let (t, recorded) = engine("CREATE TABLE test::t { id: int32, ts: datetime } WITH { time: event(ts) }");

	t.command(
		"INSERT test::t [{ id: 1, ts: '1970-01-01T00:00:05Z' }, { id: 2, ts: '1970-01-01T00:00:09Z' }, \
		 { id: 3, ts: '1970-01-01T00:00:07Z' }]",
	);

	assert_eq!(recorded.take(), vec![("table", second(9))]);
}

#[test]
fn a_processing_table_insert_reports_no_event_time() {
	// A processing table ages by the wall clock, so an advance here would hand it a second floor.
	let (t, recorded) = engine("CREATE TABLE test::t { id: int32, ts: datetime } WITH { time: processing }");

	t.command("INSERT test::t [{ id: 1, ts: '1970-01-01T00:00:05Z' }]");

	assert!(recorded.take().is_empty());
}

#[test]
fn an_event_time_table_update_reports_the_time_its_rows_already_carry() {
	// An update keeps #time, so its advance must repeat the insert's time and never move past it.
	let (t, recorded) =
		engine("CREATE TABLE test::t { id: int32, v: int32, ts: datetime } WITH { time: event(ts) }");
	t.command("INSERT test::t [{ id: 1, v: 1, ts: '1970-01-01T00:00:05Z' }]");
	recorded.take();

	t.command("UPDATE test::t { id: id, v: 2 } FILTER { id == 1 }");

	assert_eq!(recorded.take(), vec![("table", second(5))]);
}

#[test]
fn an_event_time_series_insert_reports_its_newest_time() {
	let (t, recorded) =
		engine("CREATE SERIES test::s { id: int32, v: int32, ts: datetime } WITH { key: ts, time: event(ts) }");

	t.command(
		"INSERT test::s [{ id: 1, v: 1, ts: '1970-01-01T00:00:09Z' }, { id: 2, v: 2, ts: '1970-01-01T00:00:05Z' }]",
	);

	assert_eq!(recorded.take(), vec![("series", second(9))]);
}

#[test]
fn an_event_time_series_update_reports_the_time_its_rows_already_carry() {
	// The series update path writes through its own writer, so it must push like the insert does.
	let (t, recorded) =
		engine("CREATE SERIES test::s { id: int32, v: int32, ts: datetime } WITH { key: ts, time: event(ts) }");
	t.command("INSERT test::s [{ id: 1, v: 1, ts: '1970-01-01T00:00:05Z' }]");
	recorded.take();

	t.command("UPDATE test::s { v: 2 } FILTER { id == 1 }");

	assert_eq!(recorded.take(), vec![("series", second(5))]);
}

#[test]
fn an_event_time_ringbuffer_insert_reports_its_newest_time() {
	let (t, recorded) = engine(
		"CREATE RINGBUFFER test::r { id: int32, v: int32, ts: datetime } WITH { capacity: 10, time: event(ts) }",
	);

	t.command(
		"INSERT test::r [{ id: 1, v: 1, ts: '1970-01-01T00:00:09Z' }, { id: 2, v: 2, ts: '1970-01-01T00:00:05Z' }]",
	);

	assert_eq!(recorded.take(), vec![("ringbuffer", second(9))]);
}

#[test]
fn an_event_time_ringbuffer_update_reports_the_time_its_rows_already_carry() {
	let (t, recorded) = engine(
		"CREATE RINGBUFFER test::r { id: int32, v: int32, ts: datetime } WITH { capacity: 10, time: event(ts) }",
	);
	t.command("INSERT test::r [{ id: 1, v: 1, ts: '1970-01-01T00:00:05Z' }]");
	recorded.take();

	t.command("UPDATE test::r { id: id, v: 2 } FILTER { id == 1 }");

	assert_eq!(recorded.take(), vec![("ringbuffer", second(5))]);
}

#[test]
fn a_bulk_insert_into_an_event_time_table_reports_its_newest_time() {
	// Bulk writes skip the RQL insert instruction, so they must reach the same push.
	let (t, recorded) = engine("CREATE TABLE test::t { id: int32, ts: datetime } WITH { time: event(ts) }");

	let mut builder = t.bulk_insert(TestEngine::identity());
	builder.table("test::t")
		.row(params! { id: 1, ts: Value::DateTime(second(9)) })
		.row(params! { id: 2, ts: Value::DateTime(second(5)) })
		.done();
	builder.execute().unwrap();

	assert_eq!(recorded.take(), vec![("table", second(9))]);
}
