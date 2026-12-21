// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	frame::Frame,
	row::bytes::{EncodedBytes, SHAPE_HEADER_SIZE},
};
use reifydb_core::key::{any::TaggedKey, row::RowKey};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::row_values;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	params::Params,
	util::cowvec::CowVec,
	value::{Value, datetime::DateTime, identity::IdentityId, row_number::RowNumber, system_columns::SystemColumn},
};

const BLOCK_TIME: &str = "@2020-01-01T00:00:00Z";

fn block_time() -> DateTime {
	DateTime::from_ymd_hms(2020, 1, 1, 0, 0, 0).unwrap()
}

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t
}

fn query_internal(t: &TestEngine, rql: &str) -> Vec<Frame> {
	let result = t.begin_query(IdentityId::system()).unwrap().rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.frames
}

fn datetimes(frame: &Frame, column: SystemColumn) -> Vec<DateTime> {
	row_values(&frame.layout, &frame.rows, column.name())
		.into_iter()
		.map(|value| match value {
			Value::DateTime(datetime) => datetime,
			other => panic!("{column} must hold a datetime, got {other:?}"),
		})
		.collect()
}

fn only_time(t: &TestEngine, rql: &str) -> DateTime {
	let frames = query_internal(t, rql);
	let time = datetimes(&frames[0], SystemColumn::Time);
	assert_eq!(time.len(), 1, "expected exactly one row from `{rql}`");
	time[0]
}

#[test]
fn a_processing_time_update_keeps_the_arrival_time() {
	// The clock advances a year before the update, otherwise a caller passing the arrival clock stays invisible.
	let t = engine();
	t.admin("CREATE TABLE test::audit { id: int32, note: utf8 } WITH { time: processing }");
	t.command(r#"INSERT test::audit [{ id: 1, note: "before" }]"#);

	let inserted_time = only_time(&t, "FROM test::audit");

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command(r#"UPDATE test::audit { note: "after" } FILTER { id == 1 }"#);
	t.command(r#"INSERT test::audit [{ id: 2, note: "later" }]"#);

	assert_eq!(
		only_time(&t, "FROM test::audit | filter { id == 1 }"),
		inserted_time,
		"#time must not move on a processing-time update"
	);
	assert!(
		only_time(&t, "FROM test::audit | filter { id == 2 }") > inserted_time,
		"a later insert must carry a later #time, or the clock never advanced and this test proves nothing"
	);
}

#[test]
fn an_event_time_update_of_an_unrelated_column_leaves_time_alone() {
	// A re-stamp on every update breaks only here: where the populator is edited, the populator
	// and the new #time agree by construction and hide it.
	let t = engine();
	t.admin("CREATE TABLE test::trades { id: int32, qty: int32, at: datetime } WITH { time: event(at) }");
	t.command(&format!(r#"INSERT test::trades [{{ id: 1, qty: 10, at: {BLOCK_TIME} }}]"#));

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command("UPDATE test::trades { qty: 99 } FILTER { id == 1 }");

	assert_eq!(
		only_time(&t, "FROM test::trades"),
		block_time(),
		"an edit that does not touch the populator must not move #time"
	);
}

#[test]
fn a_ringbuffer_update_follows_the_same_life_as_a_table() {
	// The ringbuffer must keep #time on a processing-time update, otherwise it re-dates rows to the clock.
	let t = engine();
	t.admin("CREATE RINGBUFFER test::recent { id: int32, note: utf8 } WITH { capacity: 8, time: processing }");
	t.command(r#"INSERT test::recent [{ id: 1, note: "before" }]"#);
	let inserted_time = only_time(&t, "FROM test::recent");

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command(r#"UPDATE test::recent { note: "after" } FILTER { id == 1 }"#);
	assert_eq!(only_time(&t, "FROM test::recent"), inserted_time, "processing-time ringbuffer");
}

#[test]
fn a_series_update_follows_the_same_life_as_a_table() {
	// An update must keep #time from the populator, never from the series key or the clock.
	let t = engine();
	t.admin("CREATE SERIES test::metrics { ts: int64, note: utf8 } WITH { key: ts, time: processing }");
	t.command(r#"INSERT test::metrics [{ ts: 1000, note: "before" }]"#);
	let inserted_time = only_time(&t, "FROM test::metrics");

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command(r#"UPDATE test::metrics { note: "after" } FILTER { ts == 1000 }"#);
	assert_eq!(only_time(&t, "FROM test::metrics"), inserted_time, "processing-time series");

	let t = engine();
	t.admin("CREATE SERIES test::readings { ts: int64, at: datetime, v: int32 } WITH { key: ts, time: event(at) }");
	t.command(&format!(r#"INSERT test::readings [{{ ts: 1000, at: {BLOCK_TIME}, v: 1 }}]"#));

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command("UPDATE test::readings { v: 2 } FILTER { ts == 1000 }");
	assert_eq!(only_time(&t, "FROM test::readings"), block_time(), "event-time series");
}

#[test]
fn an_update_over_a_stored_row_without_a_time_fails_instead_of_inventing_one() {
	// A stored row always carries #time, so one without it is corrupt and an update must not stamp a fresh time.
	let t = engine();
	t.admin("CREATE TABLE test::audit { id: int32, note: utf8 } WITH { time: processing }");
	t.command(r#"INSERT test::audit [{ id: 1, note: "before" }]"#);
	let mut admin = t.inner().begin_admin(TestEngine::identity()).unwrap();
	let catalog = t.inner().catalog();
	let namespace = catalog.find_namespace_by_name(&mut Transaction::Admin(&mut admin), "test").unwrap().unwrap();
	let table = catalog
		.find_table_by_name(&mut Transaction::Admin(&mut admin), namespace.id(), "audit")
		.unwrap()
		.unwrap();
	let key: TaggedKey = RowKey::new(table.id, RowNumber(1)).into();
	let stored = admin.get(&[key.clone()]).unwrap().pop().flatten().expect("the inserted row is stored");
	let mut bytes = stored.bytes.0.to_vec();
	bytes[SHAPE_HEADER_SIZE - 1] = 0;
	admin.set(vec![(key, EncodedBytes(CowVec::new(bytes)))]).unwrap();
	admin.commit().unwrap();

	let result = t.inner().command_as(
		TestEngine::identity(),
		r#"UPDATE test::audit { note: "after" } FILTER { id == 1 }"#,
		Params::None,
	);

	let err = result.error.expect("an update over a row without #time must fail").diagnostic();
	assert_eq!(err.code, "INTERNAL_ERROR", "got {:?}: {}", err.code, err.message);
	assert!(err.message.contains("has no #time"), "{}", err.message);
}
