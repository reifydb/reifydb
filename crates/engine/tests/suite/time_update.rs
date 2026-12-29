// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::row_values};
use reifydb_value::{
	params::Params,
	value::{Value, datetime::DateTime, identity::IdentityId, system_columns::SystemColumn},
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

fn query_internal(t: &TestEngine, rql: &str) -> Vec<ResultSet> {
	let result = t.begin_query(IdentityId::system()).unwrap().rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.result_sets
}

fn datetimes(result_set: &ResultSet, column: SystemColumn) -> Vec<DateTime> {
	row_values(&result_set.layout, &result_set.rows, column.name())
		.into_iter()
		.map(|value| match value {
			Value::DateTime(datetime) => datetime,
			other => panic!("{column} must hold a datetime, got {other:?}"),
		})
		.collect()
}

fn only_time(t: &TestEngine, rql: &str) -> DateTime {
	let result_sets = query_internal(t, rql);
	let time = datetimes(&result_sets[0], SystemColumn::Time);
	assert_eq!(time.len(), 1, "expected exactly one row from `{rql}`");
	time[0]
}

#[test]
fn a_processing_time_update_stamps_the_update_time() {
	// The clock advances a year before the update, otherwise keeping the insert time stays invisible.
	let t = engine();
	t.admin("CREATE TABLE test::audit { id: int32, note: utf8 } WITH { time: processing }");
	t.command(r#"INSERT test::audit [{ id: 1, note: "before" }]"#);

	let inserted_time = only_time(&t, "FROM test::audit");

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command(r#"UPDATE test::audit { note: "after" } FILTER { id == 1 }"#);
	t.command(r#"INSERT test::audit [{ id: 2, note: "later" }]"#);

	let updated_time = only_time(&t, "FROM test::audit | filter { id == 1 }");
	assert!(updated_time > inserted_time, "#time must move to the update clock on a processing-time update");
	assert_eq!(
		updated_time,
		only_time(&t, "FROM test::audit | filter { id == 2 }"),
		"the update must stamp exactly the clock an insert at the same instant gets"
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
	// The ringbuffer must stamp the update clock on a processing-time update, never keep the insert time.
	let t = engine();
	t.admin("CREATE RINGBUFFER test::recent { id: int32, note: utf8 } WITH { capacity: 8, time: processing }");
	t.command(r#"INSERT test::recent [{ id: 1, note: "before" }]"#);
	let inserted_time = only_time(&t, "FROM test::recent");

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command(r#"UPDATE test::recent { note: "after" } FILTER { id == 1 }"#);
	t.command(r#"INSERT test::recent [{ id: 2, note: "later" }]"#);
	let updated_time = only_time(&t, "FROM test::recent | filter { id == 1 }");
	assert!(updated_time > inserted_time, "processing-time ringbuffer must move #time on update");
	assert_eq!(updated_time, only_time(&t, "FROM test::recent | filter { id == 2 }"), "processing-time ringbuffer");
}

#[test]
fn a_series_update_follows_the_same_life_as_a_table() {
	// A processing update must stamp the clock and an event update the populator, never the series key.
	let t = engine();
	t.admin("CREATE SERIES test::metrics { ts: int64, note: utf8 } WITH { key: ts, time: processing }");
	t.command(r#"INSERT test::metrics [{ ts: 1000, note: "before" }]"#);
	let inserted_time = only_time(&t, "FROM test::metrics");

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command(r#"UPDATE test::metrics { note: "after" } FILTER { ts == 1000 }"#);
	t.command(r#"INSERT test::metrics [{ ts: 2000, note: "later" }]"#);
	let updated_time = only_time(&t, "FROM test::metrics | filter { ts == 1000 }");
	assert!(updated_time > inserted_time, "processing-time series must move #time on update");
	assert_eq!(updated_time, only_time(&t, "FROM test::metrics | filter { ts == 2000 }"), "processing-time series");

	let t = engine();
	t.admin("CREATE SERIES test::readings { ts: int64, at: datetime, v: int32 } WITH { key: ts, time: event(at) }");
	t.command(&format!(r#"INSERT test::readings [{{ ts: 1000, at: {BLOCK_TIME}, v: 1 }}]"#));

	t.mock_clock().advance_secs(365 * 24 * 60 * 60);
	t.command("UPDATE test::readings { v: 2 } FILTER { ts == 1000 }");
	assert_eq!(only_time(&t, "FROM test::readings"), block_time(), "event-time series");
}
