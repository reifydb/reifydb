// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::row_values;
use reifydb_value::value::{Value, datetime::DateTime};

const EVENT_AT: &str = "@2020-01-01T00:00:00Z";
const WALL_CLOCK_MILLIS: u64 = 1_900_000_000_000;

fn event_at() -> DateTime {
	DateTime::from_ymd_hms(2020, 1, 1, 0, 0, 0).unwrap()
}

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::events { id: int32, at: datetime } WITH { time: event(at) }");
	t.admin("CREATE TABLE test::info { id: int32, label: utf8 }");
	t.admin("CREATE TABLE test::more { id: int32, note: utf8 }");
	t.mock_clock().set_millis(WALL_CLOCK_MILLIS);
	t.command(&format!("INSERT test::events [{{ id: 1, at: {EVENT_AT} }}]"));
	t.command("INSERT test::info [{ id: 1, label: 'one' }, { id: 9, label: 'nine' }]");
	t.mock_clock().advance_secs(60);
	t.command("INSERT test::more [{ id: 1, note: 'later' }]");
	t
}

fn times(t: &TestEngine, rql: &str) -> Vec<DateTime> {
	let frames = t.query(rql);
	row_values(&frames[0].layout, &frames[0].rows, "x")
		.into_iter()
		.map(|value| match value {
			Value::DateTime(time) => time,
			other => panic!("x must hold a datetime, got {other:?}"),
		})
		.collect()
}

fn wall_clock() -> DateTime {
	DateTime::from_millis(WALL_CLOCK_MILLIS as i64)
}

#[test]
fn an_event_row_joined_to_a_processing_table_keeps_its_event_time() {
	// The wall clock is far past the event, so a max over both sides would stamp the enriched row with it.
	let t = engine();

	let joined = times(
		&t,
		"FROM test::events INNER JOIN { FROM test::info } AS i USING (id, i.id) MAP { id, x: #time }",
	);

	assert_eq!(joined, vec![event_at()], "the event side must keep its time across a processing join");
}

#[test]
fn a_processing_row_joined_to_an_event_table_takes_the_event_time() {
	// The event side wins whichever input it is, otherwise swapping the join order changes #time.
	let t = engine();

	let joined = times(
		&t,
		"FROM test::info INNER JOIN { FROM test::events } AS e USING (id, e.id) MAP { id, x: #time }",
	);

	assert_eq!(joined, vec![event_at()], "the event side must win from the right");
}

#[test]
fn an_unmatched_left_row_keeps_its_own_time_when_the_right_side_is_event_time() {
	// A left join row with no event partner has no event time to take, so it must keep its own, never none.
	let t = engine();

	let joined = times(
		&t,
		"FROM test::info LEFT JOIN { FROM test::events } AS e USING (id, e.id) FILTER { id == 9 } MAP { id, x: #time }",
	);

	assert_eq!(joined, vec![wall_clock()], "the unmatched row must keep the processing time it was inserted at");
}

#[test]
fn two_processing_tables_still_join_to_the_newer_time() {
	// D13 still holds inside one domain, otherwise the later write on the right is lost.
	let t = engine();

	let joined =
		times(&t, "FROM test::info INNER JOIN { FROM test::more } AS m USING (id, m.id) MAP { id, x: #time }");

	assert_eq!(joined, vec![DateTime::from_millis(WALL_CLOCK_MILLIS as i64 + 60_000)]);
}
