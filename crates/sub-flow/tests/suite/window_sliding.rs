// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// A sliding window is identified by the coordinate it starts at, not by its index in the
// slide sequence. These tests pin the three places that distinction is observable: which windows
// a row lands in, what a window stamps #time with, and when a window seals.

use reifydb::{
	WithSubsystem, embedded,
	testing::db::{TestDb, await_value},
};
use reifydb_codec::frame::Frame;
use reifydb_test_harness::assert::{column_values, timed_rows};
use reifydb_value::{
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId},
};

use crate::state_keys::{keyspace_keys, setup_with_metrics};

const TIMEOUT: Duration = Duration::from_seconds_const(5);

fn setup() -> TestDb {
	TestDb::from(embedded::memory().with_flow(|f| f).build().expect("build memory db with flow"))
}

fn query_internal(db: &TestDb, rql: &str) -> Vec<Frame> {
	let result = db.engine().begin_query(IdentityId::root()).expect("begin query").rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.frames
}

/// One table feeding a sliding window whose size is a whole number of slides, so the window a
/// coordinate belongs to can be worked out by hand. Window starts are multiples of the slide in
/// absolute epoch millis, so a row early in a day is still covered by windows from the previous one.
fn sliding_window(db: &TestDb, size: &str, slide: &str, drop_span: &str) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(&format!(r#"CREATE DEFERRED VIEW app::w {{ g: int32, total: int64 }} AS {{
				FROM app::t
					| window sliding {{ total: math::sum(v) }}
						with {{ duration: {size}, slide: {slide}, drop: {drop_span} }}
						by {{ g }}
			}}"#));
}

#[test]
fn a_row_lands_in_every_window_that_covers_it() {
	// Overlap is the whole point: at size 60s and slide 15s the windows starting 15s, 30s, 45s and
	// 60s cover t=70s while the one starting at 0s ends before it. The 120s drop is load-bearing -
	// every wrongly-covering window is an older one, and at zero drop it has already sealed.
	let db = setup();
	sliding_window(&db, "60s", "15s", "120s");

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 7, ts: "2026-01-01T00:01:10Z" }]"#);
	db.await_all_flows(TIMEOUT);

	let rows = db.await_exact_row_count("FROM app::w", 4, TIMEOUT);
	assert_eq!(
		rows,
		4,
		"a row at 70s must land in exactly the four 60s windows that cover it (starting at 15s, 30s, \
		 45s, 60s); view now: {:?}",
		timed_rows(&query_internal(&db, "FROM app::w"))
	);

	let frames = db.query_as_root("FROM app::w | map { total }", ()).expect("query view");
	assert_eq!(
		column_values(&frames[0], "total"),
		vec![Value::Int64(7); 4],
		"every covering window holds the same single contribution"
	);
}

#[test]
fn a_sliding_window_stamps_time_with_its_start_not_its_index() {
	// #time is where a window identified by its slide index rather than its start coordinate is
	// directly observable: an index is a small integer everything downstream reads as millis, so
	// the stamps would collapse to within four milliseconds of the epoch.
	let db = setup();
	sliding_window(&db, "60s", "15s", "0s");

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 7, ts: "2026-01-01T00:01:10Z" }]"#);
	db.await_exact_row_count("FROM app::w", 4, TIMEOUT);

	let frames = query_internal(&db, "FROM app::w | map { g, #time }");
	let mut stamped: Vec<String> = timed_rows(&frames).into_iter().map(|row| row.time.to_string()).collect();
	stamped.sort();

	assert_eq!(
		stamped,
		vec![
			"2026-01-01T00:00:15.000000000Z".to_string(),
			"2026-01-01T00:00:30.000000000Z".to_string(),
			"2026-01-01T00:00:45.000000000Z".to_string(),
			"2026-01-01T00:01:00.000000000Z".to_string(),
		],
		"each sliding window must stamp #time with its own start coordinate"
	);
}

#[test]
fn a_sliding_window_seals_size_plus_drop_after_its_start() {
	// Each window's seal instant is its own start plus size plus drop, so overlapping windows
	// holding the identical row seal at different times. A global seal cannot produce a partial
	// result, so the 7-versus-107 split is what a count check would miss.
	let db = setup();
	sliding_window(&db, "60s", "15s", "30s");

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 7, ts: "2026-01-01T00:00:00Z" }]"#);
	let covering = db.await_exact_row_count("FROM app::w", 4, TIMEOUT);
	assert_eq!(
		covering,
		4,
		"a row at T0 is covered by the four 60s windows starting T0-45s through T0; view now: {:?}",
		timed_rows(&query_internal(&db, "FROM app::w"))
	);

	db.command(r#"INSERT app::t [{ id: 2, g: 1, v: 5, ts: "2026-01-01T00:01:10Z" }]"#);
	db.await_exact_row_count("FROM app::w", 8, TIMEOUT);

	db.command(r#"INSERT app::t [{ id: 3, g: 1, v: 100, ts: "2026-01-01T00:00:00Z" }]"#);
	db.await_all_flows(TIMEOUT);

	let frames = db.query_as_root("FROM app::w | map { total }", ()).expect("query view");
	let mut totals = column_values(&frames[0], "total");
	totals.sort_by_key(|value| format!("{value:?}"));
	assert_eq!(
		totals,
		vec![
			Value::Int64(107),
			Value::Int64(107),
			Value::Int64(5),
			Value::Int64(5),
			Value::Int64(5),
			Value::Int64(5),
			Value::Int64(7),
			Value::Int64(7)
		],
		"two of the first row's four windows must still admit a row at T0 while the other two refuse it, \
		 because their starts are 30s apart and the flow watermark landed between their seal instants"
	);

	let open = query_internal(&db, "FROM app::w FILTER { total == 107 } | map { g, #time }");
	let mut stamped: Vec<String> = timed_rows(&open).into_iter().map(|row| row.time.to_string()).collect();
	stamped.sort();
	assert_eq!(
		stamped,
		vec!["2025-12-31T23:59:45.000000000Z".to_string(), "2026-01-01T00:00:00.000000000Z".to_string(),],
		"the two that took the row must be exactly the latest-starting windows, the ones whose seal instants \
		 the flow watermark has not yet reached"
	);
}

#[test]
fn a_time_sliding_row_leaves_no_row_index_once_its_windows_seal() {
	// a time sliding row must leave no row index once its windows seal, otherwise every row ever seen leaks one.
	let db = setup_with_metrics();
	sliding_window(&db, "1m", "15s", "0s");

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T10:00:10Z" }]"#);
	assert_eq!(
		await_value(4, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		4,
		"the row must land in the four windows covering it"
	);

	db.admin("call storage::advance(app::t, cast('2026-01-01T12:00:00Z', datetime))");
	assert!(db.await_all_flows(TIMEOUT), "the advance must drain");

	assert_eq!(
		await_value(0, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		0,
		"every window covering the row sealed, so their accumulators must be forgotten"
	);
	assert_eq!(keyspace_keys(&db, "ROW_INDEX"), 0, "a sealed row must not keep an index row");
}
