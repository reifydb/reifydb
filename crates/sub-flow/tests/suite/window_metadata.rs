// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// window::start, window::end, window::duration and window::last name the bucket a windowed row
// aggregated. These tests pin what each one answers and which window kinds may ask.

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{
	assert::{column_values, timed_rows},
	db::TestDb,
	prelude::*,
};
use reifydb_value::{
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId},
};

const TIMEOUT: Duration = Duration::from_seconds_const(5);

fn setup() -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f).memory()
}

fn query_internal(db: &TestDb, rql: &str) -> Vec<ResultSet> {
	let result = db.engine().begin_query(IdentityId::root()).expect("begin query").rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.result_sets
}

fn source(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
}

fn insert(db: &TestDb, id: i32, g: i32, v: i32, ts: &str) {
	db.command(&format!(r#"INSERT app::t [{{ id: {id}, g: {g}, v: {v}, ts: "{ts}" }}]"#));
}

fn text(values: &[Value]) -> Vec<String> {
	values.iter().map(|value| value.to_string()).collect()
}

#[test]
fn start_and_end_report_the_bucket_the_rows_fell_into() {
	// Two trades at 00:01:10 and 00:01:50 share the 60s bucket that runs [00:01:00, 00:02:00); the
	// trade at 00:02:30 belongs to the next one. Start and end must name that bucket, not the first
	// and last trade inside it, and one window's end must be the next window's start with no gap and
	// no overlap - a boundary that drifts to the data would leave holes between consecutive buckets.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime } AS {
			FROM app::t
				| window tumbling { n: math::count(), s: window::start(), e: window::end() }
					by { g } with { duration: 60s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 7, "2026-01-01T00:01:50Z");
	insert(&db, 3, 1, 7, "2026-01-01T00:02:30Z");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut buckets: Vec<(String, String, Value)> = text(&column_values(&result_sets[0], "s"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "e")))
		.zip(column_values(&result_sets[0], "n"))
		.map(|((start, end), n)| (start, end, n))
		.collect();
	buckets.sort();

	assert_eq!(
		buckets,
		vec![
			(
				"2026-01-01T00:01:00.000000000Z".to_string(),
				"2026-01-01T00:02:00.000000000Z".to_string(),
				Value::Int64(2)
			),
			(
				"2026-01-01T00:02:00.000000000Z".to_string(),
				"2026-01-01T00:03:00.000000000Z".to_string(),
				Value::Int64(1)
			),
		]
	);
}

#[test]
fn a_partial_window_reports_its_whole_span_not_the_part_it_has_filled() {
	// A window emits before it seals, so this row is read while only 10 seconds of a 60 second bucket
	// have happened. End must still be the boundary. Deriving it from the newest row would make every
	// pre-seal read report a shorter bucket, and a consumer bucketing on it would double-count.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime } AS {
			FROM app::t
				| window tumbling { n: math::count(), s: window::start(), e: window::end() }
					by { g } with { duration: 60s, drop: 300s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "s")), vec!["2026-01-01T00:01:00.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "e")), vec!["2026-01-01T00:02:00.000000000Z".to_string()]);
}

#[test]
fn duration_is_measured_from_the_boundary_not_read_from_the_configured_size() {
	// duration must come out of the emitted span. Returning the configured literal instead would look
	// identical here and be wrong for a session window, whose length is decided by its data.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, d: duration } AS {
			FROM app::t
				| window tumbling { n: math::count(), d: window::duration() }
					by { g } with { duration: 45s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let durations = column_values(&result_sets[0], "d");
	assert_eq!(durations.len(), 1);
	assert!(
		durations[0].to_string().contains("45"),
		"a 45s window must report a 45 second duration, got {}",
		durations[0]
	);
}

#[test]
fn window_last_reports_the_newest_event_in_the_bucket_not_the_boundary() {
	// The three answers a bucket can give are its start (00:01:00), its end (00:02:00) and the newest
	// trade it holds (00:01:50). Only the third one changes when a later trade lands, which is the
	// whole reason to ask for it, and it must never run past the end.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, l: datetime } AS {
			FROM app::t
				| window tumbling { n: math::count(), l: window::last() }
					by { g } with { duration: 60s, drop: 300s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:50Z");
	insert(&db, 2, 1, 7, "2026-01-01T00:01:10Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);
	let rows = db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	assert_eq!(rows, 1, "both trades must land in the same bucket");

	let result_sets = db.query("FROM app::w");
	assert_eq!(
		text(&column_values(&result_sets[0], "l")),
		vec!["2026-01-01T00:01:50.000000000Z".to_string()],
		"the out-of-order trade at 00:01:10 must not rewind the newest event time"
	);
}

#[test]
fn time_still_stamps_the_window_start() {
	// #time carried the window start before window::start() existed and downstream views bucket on it.
	// Threading the span through the emit path must not change what lands in the stamp.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window tumbling { n: math::count(), s: window::start() }
					by { g } with { duration: 60s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);

	let result_sets = query_internal(&db, "FROM app::w");
	let stamped: Vec<String> = timed_rows(&result_sets).into_iter().map(|row| row.time.to_string()).collect();
	assert_eq!(stamped, vec!["2026-01-01T00:01:00.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "s")), stamped);
}

#[test]
fn a_rolling_window_is_refused_a_boundary_at_define_time() {
	// A rolling window has no boundary at all - it stamps every emission with the commit time. Letting
	// the view be created would hand every row a none where a bucket start was expected, discovered
	// only by whoever read the view.
	let db = setup();
	source(&db);
	let err = db
		.try_admin(
			r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
				FROM app::t
					| window rolling { n: math::count(), s: window::start() }
						by { g } with { duration: 60s, pane: 1ms }
			}"#,
		)
		.expect_err("a rolling window must not accept window::start");
	let message = err.to_string();
	assert!(message.contains("FLOW_015"), "expected a boundary diagnostic, got: {message}");
}

#[test]
fn a_rolling_window_still_answers_window_last() {
	// window::last needs an event time, not a boundary, so the rolling rejection must not swallow it.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, l: datetime } AS {
			FROM app::t
				| window rolling { n: math::count(), l: window::last() }
					by { g } with { duration: 60s, pane: 1ms }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "l")), vec!["2026-01-01T00:01:10.000000000Z".to_string()]);
}

#[test]
fn a_grouped_aggregate_is_refused_a_window_function() {
	// An aggregate view has no window, so there is no bucket to name. Accepting it would emit a none
	// column that reads as "this bucket has no start" rather than "you cannot ask that here".
	let db = setup();
	source(&db);
	let err = db
		.try_admin(
			r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
				FROM app::t | aggregate { n: math::count(), s: window::start() } by { g }
			}"#,
		)
		.expect_err("a grouped aggregate must not accept window::start");
	let message = err.to_string();
	assert!(message.contains("FLOW_013") || message.contains("FLOW_015"), "expected a rejection, got: {message}");
}

#[test]
fn a_session_window_starts_at_its_first_event_and_ends_one_gap_past_its_last() {
	// A session span must come from its events, never from the internal session ordinal near the epoch.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime, d: duration } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start(), e: window::end(), d: window::duration() }
					by { g } with { gap: 30s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 7, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);

	let result_sets = query_internal(&db, "FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "s")), vec!["2026-01-01T00:01:10.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "e")), vec!["2026-01-01T00:01:50.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "d")), vec!["40s".to_string()]);
	let stamped: Vec<String> = timed_rows(&result_sets).into_iter().map(|row| row.time.to_string()).collect();
	assert_eq!(stamped, vec!["2026-01-01T00:01:10.000000000Z".to_string()], "#time must stamp the session start");
}

#[test]
fn a_late_event_that_extends_a_session_backwards_moves_its_start() {
	// An out-of-order event inside the gap must pull the start back, otherwise the span omits a row it counts.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start(), e: window::end() }
					by { g } with { gap: 30s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:20Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);
	insert(&db, 2, 1, 7, "2026-01-01T00:01:10Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);

	let result_sets = query_internal(&db, "FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "s")), vec!["2026-01-01T00:01:10.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "e")), vec!["2026-01-01T00:01:50.000000000Z".to_string()]);
	let stamped: Vec<String> = timed_rows(&result_sets).into_iter().map(|row| row.time.to_string()).collect();
	assert_eq!(stamped, vec!["2026-01-01T00:01:10.000000000Z".to_string()]);
}

#[test]
fn two_sessions_of_one_group_each_report_their_own_span() {
	// A rotation must not let the closed session take the new session's bounds or lose its own.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start(), e: window::end() }
					by { g } with { gap: 30s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 7, "2026-01-01T00:03:00Z");
	insert(&db, 3, 1, 7, "2026-01-01T00:03:05Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut spans: Vec<(String, String)> = text(&column_values(&result_sets[0], "s"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "e")))
		.collect();
	spans.sort();
	assert_eq!(
		spans,
		vec![
			("2026-01-01T00:01:10.000000000Z".to_string(), "2026-01-01T00:01:40.000000000Z".to_string()),
			("2026-01-01T00:03:00.000000000Z".to_string(), "2026-01-01T00:03:35.000000000Z".to_string()),
		]
	);
}

#[test]
fn a_session_touched_only_by_a_removal_shrinks_its_published_span_to_the_rows_left() {
	// A span that kept the removed row's end would disagree with a fresh run over the rows that are left.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start(), e: window::end() }
					by { g } with { gap: 30s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:10Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);
	insert(&db, 2, 1, 7, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	db.await_row_count_advancing("FROM app::w | filter { n == 1 }", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "s")), vec!["2026-01-01T00:01:10.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "e")), vec!["2026-01-01T00:01:40.000000000Z".to_string()]);
}

#[test]
fn an_update_moving_time_back_inside_a_sliding_window_takes_back_the_old_time() {
	// Taking the old row back under its new time misses the stored entry, so 01:20 and v 9 would linger.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, l: datetime, x: int32 } AS {
			FROM app::t
				| window sliding { n: math::count(), l: window::last(), x: window::last_value(v) }
					by { g } with { duration: 60s, slide: 30s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 2, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	insert(&db, 2, 1, 4, "2026-01-01T00:01:15Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_row_count_advancing("FROM app::w | filter { x == 4 }", 2, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "l")), vec!["2026-01-01T00:01:15.000000000Z".to_string(); 2]);
	assert_eq!(text(&column_values(&result_sets[0], "x")), vec!["4".to_string(); 2]);
}

#[test]
fn an_aggregate_moving_time_inside_a_sliding_window_takes_back_the_old_time() {
	// The aggregate row moves from 01:15 to 01:20, so its entry at 01:15 must be taken back, otherwise n counts it
	// twice.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin(
		"CREATE TABLE app::raw { id: int32, g: int32, k: int32, v: int32, ts: datetime } with { time: event(ts) }",
	);
	db.admin(
		"CREATE DEFERRED VIEW app::a { g: int32, k: int32, v: int32 } AS { FROM app::raw | aggregate { v: math::max(v) } by { g, k } }",
	);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, l: datetime, x: int32 } AS {
			FROM app::a
				| window sliding { n: math::count(), l: window::last(), x: window::last_value(v) }
					by { g } with { duration: 60s, slide: 30s, drop: 0s }
		}"#);

	db.command(r#"INSERT app::raw [{ id: 1, g: 1, k: 1, v: 5, ts: "2026-01-01T00:01:10Z" }]"#);
	db.command(r#"INSERT app::raw [{ id: 3, g: 1, k: 2, v: 4, ts: "2026-01-01T00:01:15Z" }]"#);
	db.await_row_count_advancing("FROM app::w | filter { x == 4 }", 2, TIMEOUT);
	db.command(r#"INSERT app::raw [{ id: 2, g: 1, k: 2, v: 9, ts: "2026-01-01T00:01:20Z" }]"#);
	db.await_row_count_advancing("FROM app::w | filter { x == 9 }", 2, TIMEOUT);
	db.await_all_flows_advancing(TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "n")), vec!["2".to_string(); 2]);
	assert_eq!(text(&column_values(&result_sets[0], "l")), vec!["2026-01-01T00:01:20.000000000Z".to_string(); 2]);
	assert_eq!(text(&column_values(&result_sets[0], "x")), vec!["9".to_string(); 2]);
}

#[test]
fn an_update_moving_time_out_of_a_sliding_window_leaves_it_and_joins_the_new_ones() {
	// Without re-routing the moved row stays counted in 00:30 and 01:00 and never reaches 02:00 or 02:30.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window sliding { n: math::count(), s: window::start() }
					by { g } with { duration: 60s, slide: 30s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 2, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	insert(&db, 2, 1, 9, "2026-01-01T00:02:40Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_exact_row_count("FROM app::w", 4, TIMEOUT);

	let windows = |db: &TestDb| {
		let result_sets = db.query("FROM app::w");
		let mut rows: Vec<(String, String)> = text(&column_values(&result_sets[0], "s"))
			.into_iter()
			.zip(text(&column_values(&result_sets[0], "n")))
			.collect();
		rows.sort();
		rows
	};
	let window = |s: &str| (format!("2026-01-01T00:{s}.000000000Z"), "1".to_string());
	assert_eq!(windows(&db), vec![window("00:30"), window("01:00"), window("02:00"), window("02:30")]);

	// The delete must follow the row index to the new windows, or 02:00 and 02:30 would keep the row.
	db.command("DELETE app::t FILTER { id == 2 }");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);
	assert_eq!(windows(&db), vec![window("00:30"), window("01:00")]);
}

#[test]
fn an_update_moving_time_back_inside_a_session_takes_back_the_old_time() {
	// Taking the old row back under its new time misses the stored entry, so 01:20 and v 9 would linger.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, l: datetime, x: int32 } AS {
			FROM app::t
				| window session { n: math::count(), l: window::last(), x: window::last_value(v) }
					by { g } with { gap: 30s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	insert(&db, 2, 1, 4, "2026-01-01T00:01:15Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_row_count_advancing("FROM app::w | filter { x == 4 }", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "l")), vec!["2026-01-01T00:01:15.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "x")), vec!["4".to_string()]);
}

#[test]
fn an_aggregate_moving_time_inside_a_session_takes_back_the_old_time() {
	// The aggregate row moves from 01:15 to 01:20, so its entry at 01:15 must be taken back, otherwise n counts it
	// twice.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin(
		"CREATE TABLE app::raw { id: int32, g: int32, k: int32, v: int32, ts: datetime } with { time: event(ts) }",
	);
	db.admin(
		"CREATE DEFERRED VIEW app::a { g: int32, k: int32, v: int32 } AS { FROM app::raw | aggregate { v: math::max(v) } by { g, k } }",
	);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, l: datetime, x: int32 } AS {
			FROM app::a
				| window session { n: math::count(), l: window::last(), x: window::last_value(v) }
					by { g } with { gap: 30s, drop: 0s }
		}"#);

	db.command(r#"INSERT app::raw [{ id: 1, g: 1, k: 1, v: 5, ts: "2026-01-01T00:01:10Z" }]"#);
	db.command(r#"INSERT app::raw [{ id: 3, g: 1, k: 2, v: 4, ts: "2026-01-01T00:01:15Z" }]"#);
	db.await_row_count_advancing("FROM app::w | filter { x == 4 }", 1, TIMEOUT);
	db.command(r#"INSERT app::raw [{ id: 2, g: 1, k: 2, v: 9, ts: "2026-01-01T00:01:20Z" }]"#);
	db.await_row_count_advancing("FROM app::w | filter { x == 9 }", 1, TIMEOUT);
	db.await_all_flows_advancing(TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "n")), vec!["2".to_string(); 1]);
	assert_eq!(text(&column_values(&result_sets[0], "l")), vec!["2026-01-01T00:01:20.000000000Z".to_string(); 1]);
	assert_eq!(text(&column_values(&result_sets[0], "x")), vec!["9".to_string(); 1]);
}

#[test]
fn an_update_moving_time_out_of_a_session_leaves_it_and_opens_a_new_one() {
	// Without re-routing the moved row stays counted in the 01:10 session and no 03:00 session ever opens.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start(), e: window::end() }
					by { g } with { gap: 30s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	insert(&db, 2, 1, 9, "2026-01-01T00:03:00Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);

	let sessions = |db: &TestDb| {
		let result_sets = db.query("FROM app::w");
		let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "s"))
			.into_iter()
			.zip(text(&column_values(&result_sets[0], "e")))
			.zip(text(&column_values(&result_sets[0], "n")))
			.map(|((start, end), n)| (start, end, n))
			.collect();
		rows.sort();
		rows
	};
	let session = |s: &str, e: &str| {
		(format!("2026-01-01T00:{s}.000000000Z"), format!("2026-01-01T00:{e}.000000000Z"), "1".to_string())
	};
	assert_eq!(sessions(&db), vec![session("01:10", "01:40"), session("03:00", "03:30")]);

	// The delete must follow the row index to the new session, or the 03:00 session would keep the row.
	db.command("DELETE app::t FILTER { id == 2 }");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);
	assert_eq!(sessions(&db), vec![session("01:10", "01:40")]);
}

#[test]
fn an_update_moving_time_forward_past_the_gap_from_the_remaining_row_splits_off_a_new_session() {
	// 01:45 is 35s after the only row left at 01:10, so a fresh run holds two sessions, not one stretched one.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, e: datetime, x: int32 } AS {
			FROM app::t
				| window session { n: math::count(), e: window::end(), x: window::last_value(v) }
					by { g } with { gap: 30s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	insert(&db, 2, 1, 4, "2026-01-01T00:01:45Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_row_count_advancing("FROM app::w | filter { x == 4 }", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "e"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "n")))
		.zip(text(&column_values(&result_sets[0], "x")))
		.map(|((end, n), x)| (end, n, x))
		.collect();
	rows.sort();
	assert_eq!(
		rows,
		vec![
			("2026-01-01T00:01:40.000000000Z".to_string(), "1".to_string(), "5".to_string()),
			("2026-01-01T00:02:15.000000000Z".to_string(), "1".to_string(), "4".to_string()),
		]
	);
}

#[test]
fn an_update_moving_a_row_alone_in_its_session_moves_that_session_to_the_new_time() {
	// The 01:10 session holds only this row, so after the move a fresh run starts it at 01:15, not 01:10.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, x: int32 } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start(), x: math::sum(v) }
					by { g } with { gap: 10s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 7, "2026-01-01T00:01:40Z");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 1 }");
	insert(&db, 1, 1, 8, "2026-01-01T00:01:15Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_row_count_advancing("FROM app::w | filter { x == 8 }", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "s"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "n")))
		.zip(text(&column_values(&result_sets[0], "x")))
		.map(|((start, n), x)| (start, n, x))
		.collect();
	rows.sort();
	assert_eq!(
		rows,
		vec![
			("2026-01-01T00:01:15.000000000Z".to_string(), "1".to_string(), "8".to_string()),
			("2026-01-01T00:01:40.000000000Z".to_string(), "1".to_string(), "7".to_string()),
		]
	);
}

#[test]
fn an_update_changing_the_group_moves_a_row_to_the_new_groups_sliding_windows() {
	// Looking the row up under its old group only would count it in g 1 twice over and never in g 2.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window sliding { n: math::count(), s: window::start() }
					by { g } with { duration: 60s, slide: 30s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 2, TIMEOUT);
	db.command("UPDATE app::t { g: 2 } FILTER { id == 2 }");
	db.await_exact_row_count("FROM app::w", 4, TIMEOUT);

	let windows = |db: &TestDb| {
		let result_sets = db.query("FROM app::w");
		let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "g"))
			.into_iter()
			.zip(text(&column_values(&result_sets[0], "s")))
			.zip(text(&column_values(&result_sets[0], "n")))
			.map(|((g, start), n)| (g, start, n))
			.collect();
		rows.sort();
		rows
	};
	let window = |g: &str, s: &str| (g.to_string(), format!("2026-01-01T00:{s}.000000000Z"), "1".to_string());
	assert_eq!(
		windows(&db),
		vec![window("1", "00:30"), window("1", "01:00"), window("2", "00:30"), window("2", "01:00")]
	);

	// The delete must find the row under its new group, or g 2 would keep it.
	db.command("DELETE app::t FILTER { id == 2 }");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);
	assert_eq!(windows(&db), vec![window("1", "00:30"), window("1", "01:00")]);
}

#[test]
fn an_update_changing_the_group_moves_a_row_into_the_new_groups_session() {
	// Only the new group's tracker can stretch g 2 back to 01:20; the old group's session must lose the row.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start() }
					by { g } with { gap: 30s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	insert(&db, 3, 2, 7, "2026-01-01T00:01:25Z");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);
	db.command("UPDATE app::t { g: 2 } FILTER { id == 2 }");
	db.await_row_count_advancing("FROM app::w | filter { g == 2 and n == 2 }", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "g"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "s")))
		.zip(text(&column_values(&result_sets[0], "n")))
		.map(|((g, start), n)| (g, start, n))
		.collect();
	rows.sort();
	assert_eq!(
		rows,
		vec![
			("1".to_string(), "2026-01-01T00:01:10.000000000Z".to_string(), "1".to_string()),
			("2".to_string(), "2026-01-01T00:01:20.000000000Z".to_string(), "2".to_string()),
		]
	);
}

#[test]
fn an_update_changing_the_group_opens_a_session_in_the_new_group_at_the_row_time() {
	// Keeping the row in its old group would count a g 2 row under g 1; dropping it loses a row a fresh run keeps.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start() }
					by { g } with { gap: 10s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 2, 7, "2026-01-01T00:01:40Z");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);
	db.command("UPDATE app::t { g: 2 } FILTER { id == 1 }");
	db.await_row_count_advancing("FROM app::w | filter { g == 2 }", 2, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "g"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "s")))
		.zip(text(&column_values(&result_sets[0], "n")))
		.map(|((g, start), n)| (g, start, n))
		.collect();
	rows.sort();
	assert_eq!(
		rows,
		vec![
			("2".to_string(), "2026-01-01T00:01:10.000000000Z".to_string(), "1".to_string()),
			("2".to_string(), "2026-01-01T00:01:40.000000000Z".to_string(), "1".to_string()),
		]
	);
}

#[test]
fn a_row_moved_to_another_group_and_back_leaves_no_stale_sliding_windows() {
	// A stale old-group index would still name 00:30 and 01:00, so the delete would empty row 1's windows.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window sliding { n: math::count(), s: window::start() }
					by { g } with { duration: 60s, slide: 30s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 2, TIMEOUT);
	db.command("UPDATE app::t { g: 2 } FILTER { id == 2 }");
	db.await_row_count_advancing("FROM app::w | filter { g == 2 }", 2, TIMEOUT);
	db.command("UPDATE app::t { g: 1 } FILTER { id == 2 }");
	db.command("DELETE app::t FILTER { id == 2 }");
	insert(&db, 2, 1, 9, "2026-01-01T00:02:40Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_row_count_advancing("FROM app::w | filter { g == 1 }", 4, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "g"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "s")))
		.zip(text(&column_values(&result_sets[0], "n")))
		.map(|((g, start), n)| (g, start, n))
		.collect();
	rows.sort();
	let window = |s: &str| ("1".to_string(), format!("2026-01-01T00:{s}.000000000Z"), "1".to_string());
	assert_eq!(rows, vec![window("00:30"), window("01:00")]);
}

#[test]
fn a_row_moved_to_another_group_and_back_leaves_no_stale_session() {
	// A stale old-group index would still name the 01:10 session, so the delete would empty it.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start() }
					by { g } with { gap: 30s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 1, 9, "2026-01-01T00:01:20Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	db.command("UPDATE app::t { g: 2 } FILTER { id == 2 }");
	db.await_row_count_advancing("FROM app::w | filter { g == 2 }", 1, TIMEOUT);
	db.command("UPDATE app::t { g: 1 } FILTER { id == 2 }");
	db.command("DELETE app::t FILTER { id == 2 }");
	insert(&db, 2, 1, 9, "2026-01-01T00:03:00Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_row_count_advancing("FROM app::w | filter { g == 1 }", 2, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 2 }");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	assert_eq!(text(&column_values(&result_sets[0], "g")), vec!["1".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "s")), vec!["2026-01-01T00:01:10.000000000Z".to_string()]);
	assert_eq!(text(&column_values(&result_sets[0], "n")), vec!["1".to_string()]);
}

#[test]
fn a_row_moved_to_another_group_and_back_then_deleted_leaves_no_stale_session() {
	// A stale old-group index would still name row 1's old session, so the delete would empty row 3's session.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start() }
					by { g } with { gap: 10s, drop: 1h }
		}"#);

	insert(&db, 1, 1, 5, "2026-01-01T00:01:10Z");
	insert(&db, 2, 2, 7, "2026-01-01T00:01:40Z");
	insert(&db, 3, 1, 9, "2026-01-01T00:01:15Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);
	db.command("UPDATE app::t { g: 2 } FILTER { id == 1 }");
	db.await_row_count_advancing("FROM app::w | filter { n == 1 }", 2, TIMEOUT);
	db.command("UPDATE app::t { g: 1 } FILTER { id == 1 }");
	db.command("DELETE app::t FILTER { id == 1 }");
	insert(&db, 1, 1, 5, "2026-01-01T00:03:00Z");
	db.await_all_flows_advancing(TIMEOUT);
	db.await_exact_row_count("FROM app::w", 3, TIMEOUT);
	db.command("DELETE app::t FILTER { id == 1 }");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);
	db.await_all_flows_advancing(TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut rows: Vec<(String, String, String)> = text(&column_values(&result_sets[0], "g"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "s")))
		.zip(text(&column_values(&result_sets[0], "n")))
		.map(|((g, start), n)| (g, start, n))
		.collect();
	rows.sort();
	let session = |g: &str, s: &str| (g.to_string(), format!("2026-01-01T00:{s}.000000000Z"), "1".to_string());
	assert_eq!(rows, vec![session("1", "01:15"), session("2", "01:40")]);
}

#[test]
fn late_rows_within_the_gap_of_a_closed_session_are_refused_and_leave_both_spans_as_published() {
	// Closed means final: admitting the late rows would merge them into the open session across the closed one.
	let db = setup();
	source(&db);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, n: int64, s: datetime, e: datetime } AS {
			FROM app::t
				| window session { n: math::count(), s: window::start(), e: window::end() }
					by { g } with { gap: 10s, drop: 0s }
		}"#);

	insert(&db, 1, 1, 7, "2026-01-01T00:01:40Z");
	db.await_exact_row_count("FROM app::w", 1, TIMEOUT);
	insert(&db, 2, 1, 7, "2026-01-01T00:01:51Z");
	db.await_exact_row_count("FROM app::w", 2, TIMEOUT);
	insert(&db, 3, 1, 7, "2026-01-01T00:01:42Z");
	insert(&db, 4, 1, 7, "2026-01-01T00:01:40Z");
	insert(&db, 5, 1, 7, "2026-01-01T00:01:55Z");
	db.await_row_count_advancing("FROM app::w | filter { n == 2 }", 1, TIMEOUT);

	let result_sets = db.query("FROM app::w");
	let mut spans: Vec<(String, String)> = text(&column_values(&result_sets[0], "s"))
		.into_iter()
		.zip(text(&column_values(&result_sets[0], "e")))
		.collect();
	spans.sort();
	assert_eq!(
		spans,
		vec![
			("2026-01-01T00:01:40.000000000Z".to_string(), "2026-01-01T00:01:50.000000000Z".to_string()),
			("2026-01-01T00:01:51.000000000Z".to_string(), "2026-01-01T00:02:05.000000000Z".to_string()),
		]
	);
}
