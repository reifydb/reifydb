// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// Windows seal off the flow watermark, the minimum over every source feeding the flow.

use std::thread::sleep;

use reifydb_testing::{
	assert::{assert_same_timed_rows, timed_rows},
	db::TestDb,
	prelude::*,
};
use reifydb_value::value::duration::Duration;

use crate::state_keys::keyspace_keys;

const TIMEOUT: Duration = Duration::from_seconds_const(5);

const ORDERING_CORPUS: [(i32, i32, i32, &str); 4] = [
	(1, 1, 3, "2026-01-01T00:00:00.100Z"),
	(2, 1, 4, "2026-01-01T00:00:00.900Z"),
	(3, 1, 5, "2026-01-01T00:00:01.100Z"),
	(4, 2, 6, "2026-01-01T00:00:01.900Z"),
];

fn setup() -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f).memory()
}

/// Two tables feeding one tumbling window through UNION, so the flow watermark is a real
/// min-merge rather than a single source's own progress.
fn two_source_window(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::fast { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE TABLE app::slow { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, total: int64 } AS {
			FROM app::fast UNION { FROM app::slow }
				| window tumbling { total: math::sum(v) }
					with { duration: 1s, drop: 0s }
					by { g }
		}"#);
}

#[test]
fn a_window_cannot_seal_ahead_of_the_slowest_source_feeding_it() {
	// Sealing consumes the flow watermark, the min over sources, so a source racing ahead must not
	// close a bucket a quiet sibling still feeds. A sealed window keeps the aggregate it already
	// published, so admission - offering the bucket another row - is the only observable.
	let db = setup();
	two_source_window(&db);

	db.command(r#"INSERT app::fast [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00Z" }]"#);
	db.await_row_count_advancing("FROM app::w FILTER { total == 5 }", 1, TIMEOUT);

	// app::fast runs past bucket 0's seal instant, but min(10s, 0) is still 0, so nothing may seal.
	db.command(r#"INSERT app::fast [{ id: 2, g: 1, v: 7, ts: "2026-01-01T00:00:10Z" }]"#);
	db.await_row_count_advancing("FROM app::w FILTER { total == 7 }", 1, TIMEOUT);

	db.command(r#"INSERT app::fast [{ id: 3, g: 1, v: 100, ts: "2026-01-01T00:00:00.500Z" }]"#);
	let admitted = db.await_exact_row_count("FROM app::w FILTER { total == 105 }", 1, TIMEOUT);
	assert_eq!(
		admitted,
		1,
		"bucket 0 refused a row while app::slow was still at zero, so it sealed ahead of the slowest \
		 source; view now: {:?}",
		db.query_as_root("FROM app::w", ())
	);

	// The slow source finally reports, lifting the min past bucket 0's seal instant.
	db.command(r#"INSERT app::slow [{ id: 4, g: 1, v: 9, ts: "2026-01-01T00:00:10Z" }]"#);
	db.await_row_count_advancing("FROM app::w FILTER { total == 16 }", 1, TIMEOUT);

	db.command(r#"INSERT app::fast [{ id: 5, g: 1, v: 1000, ts: "2026-01-01T00:00:00.500Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);

	let sealed = db.await_exact_row_count("FROM app::w FILTER { total == 105 }", 1, TIMEOUT);
	assert_eq!(
		sealed,
		1,
		"bucket 0 must seal once every source has passed its seal instant, refusing the 1000 instead of \
		 folding it in; view now: {:?}",
		db.query_as_root("FROM app::w", ())
	);
}

#[test]
fn a_source_that_never_reports_holds_every_window_open() {
	// A source hydrates its flow watermark to zero, not to now, so a flow holding a source nobody writes
	// must keep every window open rather than sealing on the sources that are moving - otherwise a
	// misconfigured pipeline looks healthy while publishing partial aggregates.
	let db = setup();
	two_source_window(&db);

	db.command(r#"INSERT app::fast [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00Z" }]"#);
	db.await_row_count_advancing("FROM app::w FILTER { total == 5 }", 1, TIMEOUT);

	for (id, at) in [(2, "00:01:00"), (3, "00:05:00"), (4, "01:00:00")] {
		db.command(&format!(r#"INSERT app::fast [{{ id: {id}, g: 1, v: 1, ts: "2026-01-01T{at}Z" }}]"#));
	}
	db.await_all_flows_advancing(TIMEOUT);

	let live = db.await_exact_row_count("FROM app::w FILTER { total == 5 }", 1, TIMEOUT);
	assert_eq!(
		live,
		1,
		"an hour of progress on one source sealed a window while a sibling source had never reported; \
		 view now: {:?}",
		db.query_as_root("FROM app::w", ())
	);
}

/// One table feeding a tumbling window, with the drop left to the caller so a corpus can be run
/// either entirely inside the windows' seal spans or past them.
fn ordering_pair(drop_span: &str) -> (TestDb, TestDb) {
	let pair = (setup(), setup());
	for db in [&pair.0, &pair.1] {
		db.admin("CREATE NAMESPACE app");
		db.admin(
			"CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }",
		);
		db.admin(&format!(r#"CREATE DEFERRED VIEW app::w {{ g: int32, total: int64 }} AS {{
				FROM app::t
					| window tumbling {{ total: math::sum(v) }}
						with {{ duration: 1s, drop: {drop_span} }}
						by {{ g }}
			}}"#));
	}
	pair
}

fn insert_row(db: &TestDb, (id, g, v, ts): (i32, i32, i32, &str)) {
	db.command(&format!(r#"INSERT app::t [{{ id: {id}, g: {g}, v: {v}, ts: "{ts}" }}]"#));
}

fn view_rows(db: &TestDb) -> Vec<reifydb::ResultSet> {
	db.query_as_root("FROM app::w | map { g, total }", ()).expect("query view")
}

#[test]
fn two_arrival_orders_of_the_same_corpus_produce_the_same_open_windows() {
	// Bucketing, grouping, aggregation and the #time stamp must be pure functions of the data, so
	// a different arrival order lands the same windows with the same stamps. The 10s drop holds
	// every window open, so admission cannot depend on order either.
	let (forward, reverse) = ordering_pair("10s");

	for row in ORDERING_CORPUS {
		insert_row(&forward, row);
	}
	for row in ORDERING_CORPUS.into_iter().rev() {
		insert_row(&reverse, row);
	}
	forward.await_all_flows_advancing(TIMEOUT);
	reverse.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		forward.await_exact_row_count("FROM app::w", 3, TIMEOUT),
		3,
		"the corpus must leave three windows for the comparison below to mean anything; got {:?}",
		timed_rows(&view_rows(&forward))
	);
	assert_eq!(
		forward.await_exact_row_count("FROM app::w FILTER { total == 7 }", 1, TIMEOUT),
		1,
		"bucket 0 must hold both of its contributions, or the two-contributor case this test rests on \
		 never happened; got {:?}",
		timed_rows(&view_rows(&forward))
	);
	assert_same_timed_rows(&view_rows(&forward), &view_rows(&reverse));
}

#[test]
fn a_transaction_is_one_arrival_so_no_row_in_it_is_late_against_its_own_siblings() {
	// A commit is one unit of arrival: its rows carry no order against each other, so admission
	// must read the flow watermark as it stood before the commit. That is what lets a bulk load carry
	// an hour of history into a 1s window instead of keeping only its newest bucket.
	let (batched, split) = ordering_pair("0s");

	batched.command(
		r#"INSERT app::t [
			{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00.500Z" },
			{ id: 2, g: 1, v: 7, ts: "2026-01-01T00:00:10Z" }
		]"#,
	);
	batched.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		batched.await_exact_row_count("FROM app::w FILTER { total == 5 }", 1, TIMEOUT),
		1,
		"both rows arrived in one transaction, so the 10s row must not have sealed its sibling's \
		 bucket; view now: {:?}",
		timed_rows(&view_rows(&batched))
	);

	insert_row(&split, (1, 1, 7, "2026-01-01T00:00:10Z"));
	split.await_all_flows_advancing(TIMEOUT);
	insert_row(&split, (2, 1, 5, "2026-01-01T00:00:00.500Z"));
	split.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		split.await_exact_row_count("FROM app::w FILTER { total == 5 }", 0, TIMEOUT),
		0,
		"committed after the 10s row, the same row is genuinely late and must be refused, or the \
		 batched half above proves nothing; view now: {:?}",
		timed_rows(&view_rows(&split))
	);
}

#[test]
fn whether_a_sealed_bucket_was_published_at_all_depends_on_arrival_order() {
	// A sealed window keeps the aggregate it already published, so whether a bucket was published
	// before its seal instant passed follows the commit log. Determinism is per-log: a different commit
	// order is a different input, and only late data makes that difference visible.
	let (forward, reverse) = ordering_pair("0s");

	for row in ORDERING_CORPUS {
		insert_row(&forward, row);
	}
	for row in ORDERING_CORPUS.into_iter().rev() {
		insert_row(&reverse, row);
	}
	forward.await_all_flows_advancing(TIMEOUT);
	reverse.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		forward.await_exact_row_count("FROM app::w FILTER { total == 7 }", 1, TIMEOUT),
		1,
		"forward admitted bucket 0 before its 1.001s seal instant, so its sealed window must still hold 7; \
		 view now: {:?}",
		timed_rows(&view_rows(&forward))
	);
	assert_eq!(
		reverse.await_exact_row_count("FROM app::w FILTER { total == 7 }", 0, TIMEOUT),
		0,
		"reverse saw bucket 0's rows only after the 1.9s row had sealed it, so the bucket must never \
		 have been published; view now: {:?}",
		timed_rows(&view_rows(&reverse))
	);

	let open = "FROM app::w FILTER { total == 5 or total == 6 } | map { g, total }";
	assert_eq!(
		forward.await_exact_row_count(open, 2, TIMEOUT),
		2,
		"the bucket at 1s never sealed, so both its groups must be present in forward; view now: {:?}",
		timed_rows(&view_rows(&forward))
	);
	assert_same_timed_rows(
		&forward.query_as_root(open, ()).expect("query view"),
		&reverse.query_as_root(open, ()).expect("query view"),
	);
}

#[test]
fn a_window_stays_open_while_the_wall_clock_runs_past_it() {
	// This is the integration-level statement of the defect that motivated the #time work: a
	// window is coordinated by event time, so the wall clock running ahead must not close it.
	// Production replayed a corpus of July blocks on an August clock and every bucket was sealed
	// away before it could publish.
	//
	// Both rows carry the SAME ts and are inserted 2.5s of wall clock apart, which is longer than
	// the 2s window. If anything anywhere reaches for a processing clock, the second row lands in
	// a fresh bucket and the total is 5 and 7 rather than one bucket of 12.
	//
	// This replaces a pair of views that differed only in a declared time domain. Views no longer
	// declare one, so the processing half became a byte-identical copy of this one.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::e { g: int32, total: int64 } AS {
			FROM app::t
				| window tumbling { total: math::sum(v) }
					with { duration: 2s, drop: 0s }
					by { g }
		}"#);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00Z" }]"#);
	assert_eq!(
		db.await_row_count_advancing("FROM app::e FILTER { total == 5 }", 1, TIMEOUT),
		1,
		"the window must publish before the wall clock is advanced, or the assertion below is \
		 vacuous against a window that never existed"
	);

	// Not a synchronisation wait: the quiet interval is longer than the window, so a coordinate
	// taken from arrival would put the next row in a different bucket.
	sleep(Duration::from_milliseconds_const(2_500).to_std());

	db.command(r#"INSERT app::t [{ id: 2, g: 1, v: 7, ts: "2026-01-01T00:00:00Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_exact_row_count("FROM app::e FILTER { total == 12 }", 1, TIMEOUT),
		1,
		"both rows carry the same event time, so they belong to one window however far the wall \
		 clock has run; a split into two buckets means something read a processing clock. view \
		 now: {:?}",
		db.query_as_root("FROM app::e", ())
	);
	assert_eq!(
		db.await_exact_row_count("FROM app::e", 1, TIMEOUT),
		1,
		"one event-time bucket means exactly one published row; view now: {:?}",
		db.query_as_root("FROM app::e", ())
	);
}

#[test]
fn a_session_that_keeps_extending_seals_only_after_its_final_gap() {
	// A session's seal instant moves every time the session extends, so the armed timer must be
	// disarmed; a stale one fires mid-stream and publishes a partial aggregate. Every row here
	// lands inside the previous row's 2s gap, so all four must survive as one window.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::s { g: int32, total: int64 } AS {
			FROM app::t
				| window session { total: math::sum(v) }
					with { gap: 2s, drop: 0s }
					by { g }
		}"#);

	for (id, at) in [(1, "00:00:00"), (2, "00:00:01"), (3, "00:00:02"), (4, "00:00:03")] {
		db.command(&format!(r#"INSERT app::t [{{ id: {id}, g: 1, v: 10, ts: "2026-01-01T{at}Z" }}]"#));
		db.await_all_flows_advancing(TIMEOUT);
	}

	let whole = db.await_exact_row_count("FROM app::s FILTER { total == 40 }", 1, TIMEOUT);
	assert_eq!(
		whole,
		1,
		"four rows one second apart inside a two second gap are ONE session totalling 40; a split means \
		 a superseded seal timer fired; view now: {:?}",
		db.query_as_root("FROM app::s", ())
	);
}

#[test]
fn a_row_at_the_epoch_is_refused_once_its_window_has_sealed() {
	// Zero is a legitimate coordinate, not a "no value" marker. A row at the Unix epoch reaching a
	// window that holds no state yet must be refused like any other late row, not waved through by
	// a zero-means-unknown shortcut. Its window [0s, 1s) sealed at 4.001s, long before it arrives.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, total: int64 } AS {
			FROM app::t
				| window tumbling { total: math::sum(v) }
					with { duration: 1s, drop: 3s }
					by { g }
		}"#);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 10, ts: "1970-01-01T00:00:20Z" }]"#);
	db.await_row_count_advancing("FROM app::w FILTER { total == 10 }", 1, TIMEOUT);

	// Carries the flow watermark past the 20s window's 24.001s seal instant, so it actually advances.
	db.command(r#"INSERT app::t [{ id: 2, g: 1, v: 20, ts: "1970-01-01T00:00:30Z" }]"#);
	assert_eq!(
		db.await_row_count_advancing("FROM app::w FILTER { total == 20 }", 1, TIMEOUT),
		1,
		"the 30s row never reached the view"
	);

	db.command(r#"INSERT app::t [{ id: 3, g: 1, v: 99, ts: "1970-01-01T00:00:00Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);

	let epoch_window = db.await_exact_row_count("FROM app::w FILTER { total == 99 }", 0, TIMEOUT);
	assert_eq!(
		epoch_window,
		0,
		"a row at coordinate 0 belongs to a window that sealed at 4.001s and must be refused like any \
		 other late row; view now: {:?}",
		timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
	);
}

fn sealed_window_source(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, s: datetime, total: int64 } AS {
			FROM app::t
				| window tumbling { s: window::start(), total: math::sum(v) }
					with { duration: 1s, drop: 0s }
					by { g }
		}"#);
	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 10, ts: "1970-01-01T00:00:20Z" }]"#);
	db.command(r#"INSERT app::t [{ id: 2, g: 2, v: 20, ts: "1970-01-01T00:00:30Z" }]"#);
	db.await_row_count_advancing("FROM app::w FILTER { g == 2 }", 1, TIMEOUT);
}

#[test]
fn a_delete_of_a_row_in_a_sealed_window_keeps_its_published_total() {
	// A sealed window's state is forgotten, so applying the remove would publish a total built from nothing.
	let db = setup();
	sealed_window_source(&db);

	db.command("DELETE app::t FILTER { id == 1 }");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_exact_row_count("FROM app::w FILTER { g == 1 and total == 10 }", 1, TIMEOUT),
		1,
		"the 20s window sealed once the 30s row arrived, so the delete must be dropped; view now: {:?}",
		timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
	);
}

#[test]
fn an_update_moving_a_row_out_of_a_sealed_window_is_refused() {
	// A time move out of a sealed window must be refused, otherwise the row is counted again in the open window.
	let db = setup();
	sealed_window_source(&db);

	let err = db
		.try_command(r#"UPDATE app::t { ts: "1970-01-01T00:00:30Z" } FILTER { id == 1 }"#)
		.expect_err("a time move out of a sealed window must be refused");
	assert_eq!(err.0.code, "UPDATE_006", "{err:?}");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_exact_row_count("FROM app::w FILTER { g == 1 }", 1, TIMEOUT),
		1,
		"the update must not open a second window for the moved row; view now: {:?}",
		timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
	);
	assert_eq!(
		db.await_exact_row_count(
			"FROM app::w FILTER { g == 1 and total == 10 and s == cast('1970-01-01T00:00:20Z', datetime) }",
			1,
			TIMEOUT
		),
		1,
		"the sealed 20s window must keep 10; view now: {:?}",
		timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
	);
}

#[test]
fn an_update_moving_a_row_into_a_sealed_window_is_refused() {
	// A time move into a sealed window must be refused, otherwise the open window loses the row while the sealed
	// one never gains it.
	let db = setup();
	sealed_window_source(&db);

	let err = db
		.try_command(r#"UPDATE app::t { ts: "1970-01-01T00:00:20Z" } FILTER { id == 2 }"#)
		.expect_err("a time move into a sealed window must be refused");
	assert_eq!(err.0.code, "UPDATE_006", "{err:?}");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_exact_row_count("FROM app::w FILTER { g == 2 }", 1, TIMEOUT),
		1,
		"the update must leave exactly one window for the row; view now: {:?}",
		timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
	);
	assert_eq!(
		db.await_exact_row_count(
			"FROM app::w FILTER { g == 2 and total == 20 and s == cast('1970-01-01T00:00:30Z', datetime) }",
			1,
			TIMEOUT
		),
		1,
		"the open 30s window must keep 20; view now: {:?}",
		timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
	);
}

#[test]
fn an_update_from_a_sealed_window_into_an_open_one_applies_only_its_open_side() {
	// An aggregate row moving out of sealed 20s must leave 20s as published and still reach open 31s, otherwise
	// g1's new state is lost.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(
		"CREATE DEFERRED VIEW app::agg { g: int32, n: int64, top: int32 } AS { FROM app::t | aggregate { n: math::count(), top: math::max(v) } by { g } }",
	);
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, s: datetime, n: int64, top: int32 } AS {
			FROM app::agg
				| window tumbling { s: window::start(), n: math::count(), top: math::max(top) }
					with { duration: 1s, drop: 0s }
					by { g }
		}"#);
	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "1970-01-01T00:00:20Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);
	db.command(r#"INSERT app::t [{ id: 2, g: 2, v: 7, ts: "1970-01-01T00:00:30Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);

	db.command(r#"INSERT app::t [{ id: 3, g: 1, v: 9, ts: "1970-01-01T00:00:31Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);

	let expected = [
		(
			"sealed 20s keeps its published row",
			"g == 1 and n == 1 and top == 5 and s == cast('1970-01-01T00:00:20Z', datetime)",
		),
		("30s is untouched", "g == 2 and n == 1 and top == 7 and s == cast('1970-01-01T00:00:30Z', datetime)"),
		(
			"open 31s takes the moved row",
			"g == 1 and n == 1 and top == 9 and s == cast('1970-01-01T00:00:31Z', datetime)",
		),
	];
	for (why, filter) in expected {
		assert_eq!(
			db.await_exact_row_count(&format!("FROM app::w FILTER {{ {filter} }}"), 1, TIMEOUT),
			1,
			"{why}; view now: {:?}",
			timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
		);
	}
	assert_eq!(
		db.await_exact_row_count("FROM app::w", 3, TIMEOUT),
		3,
		"no other window may appear; view now: {:?}",
		timed_rows(&db.query_as_root("FROM app::w", ()).expect("query view"))
	);
}

fn tumbling_view(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::w { g: int32, total: int64 } AS {
			FROM app::t
				| window tumbling { total: math::sum(v) }
					with { duration: 1m, drop: 0s }
					by { g }
		}"#);
}

#[test]
fn a_tumbling_window_emptied_by_retraction_frees_its_accumulator_once_it_seals() {
	// a window emptied by retraction must stay on the seal schedule, otherwise its accumulator is never forgotten.
	let db = setup();
	tumbling_view(&db);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T10:00:10Z" }]"#);
	assert_eq!(
		db.await_value(1, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		1,
		"the window's accumulator must be visible"
	);

	db.command("DELETE app::t FILTER { id == 1 }");
	db.await_all_flows_advancing(TIMEOUT);
	db.admin("call storage::advance(app::t, cast('2026-01-01T12:00:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_value(0, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		0,
		"the emptied window sealed, so its accumulator must be forgotten"
	);
}

#[test]
fn a_tumbling_window_keeps_no_group_meta() {
	// a tumbling window must leave no high water row behind, otherwise every group key ever seen leaks one.
	let db = setup();
	tumbling_view(&db);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T10:00:10Z" }]"#);
	assert_eq!(
		db.await_value(1, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		1,
		"the window's accumulator must be visible"
	);
}

#[test]
fn a_session_emptied_by_retraction_frees_its_accumulator_once_it_seals() {
	// a session emptied by retraction must stay on the seal schedule, otherwise its accumulator is never forgotten.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::s { g: int32, total: int64 } AS {
			FROM app::t
				| window session { total: math::sum(v) }
					with { gap: 2s, drop: 0s }
					by { g }
		}"#);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T10:00:10Z" }]"#);
	assert_eq!(
		db.await_value(1, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		1,
		"the session's accumulator must be visible"
	);

	db.command("DELETE app::t FILTER { id == 1 }");
	db.await_all_flows_advancing(TIMEOUT);
	db.admin("call storage::advance(app::t, cast('2026-01-01T12:00:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_value(0, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		0,
		"the emptied session sealed, so its accumulator must be forgotten"
	);
}

#[test]
fn a_zero_gap_session_frees_its_accumulator_once_it_seals() {
	// a zero gap session must still seal once the flow watermark passes it, otherwise it is never forgotten.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::s { g: int32, total: int64 } AS {
			FROM app::t
				| window session { total: math::sum(v) }
					with { gap: 0s, drop: 0s }
					by { g }
		}"#);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T10:00:10Z" }]"#);
	assert_eq!(
		db.await_value(1, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		1,
		"the session's accumulator must be visible"
	);

	db.admin("call storage::advance(app::t, cast('2026-01-01T12:00:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_value(0, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		0,
		"the zero gap session sealed, so its accumulator must be forgotten"
	);
}

#[test]
fn a_session_group_keeps_no_tracker_once_its_sessions_seal() {
	// a group whose sessions all sealed must drop its tracker, otherwise every group key ever seen leaks one.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::s { g: int32, total: int64 } AS {
			FROM app::t
				| window session { total: math::sum(v) }
					with { gap: 2s, drop: 0s }
					by { g }
		}"#);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T10:00:10Z" }]"#);
	assert_eq!(
		db.await_value(1, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		1,
		"the session's accumulator must be visible"
	);
	assert!(keyspace_keys(&db, "SESSION") > 0, "precondition: the open session must report its tracker");

	db.admin("call storage::advance(app::t, cast('2026-01-01T12:00:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_value(0, TIMEOUT, || keyspace_keys(&db, "SESSION")),
		0,
		"every session of the group sealed, so its tracker must be dropped"
	);
}

#[test]
fn a_session_row_leaves_no_row_index_once_its_session_seals() {
	// a row whose session sealed must drop its index entry, otherwise every row ever seen leaks one.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin(r#"CREATE DEFERRED VIEW app::s { g: int32, total: int64 } AS {
			FROM app::t
				| window session { total: math::sum(v) }
					with { gap: 2s, drop: 0s }
					by { g }
		}"#);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T10:00:10Z" }]"#);
	assert_eq!(
		db.await_value(1, TIMEOUT, || keyspace_keys(&db, "ACCUMULATOR")),
		1,
		"the session's accumulator must be visible"
	);
	assert!(keyspace_keys(&db, "ROW_INDEX") > 0, "precondition: the open session must index its row");

	db.admin("call storage::advance(app::t, cast('2026-01-01T12:00:00Z', datetime))");
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.await_value(0, TIMEOUT, || keyspace_keys(&db, "ROW_INDEX")),
		0,
		"the row's session sealed, so its index entry must be dropped"
	);
}

#[test]
fn the_cells_of_pairs_that_stopped_trading_are_deleted_in_a_running_flow() {
	// Fails when the running flow never asks for a cell scan: a stopped pair's cell stays for good.
	let db = TestDb::builder().running_clock().with_flow(|f| f).sqlite_memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
	db.admin("CREATE DEFERRED WINDOWED VIEW GROUP app::grp { g: int32, total: int64 } WITH { members: [ \
		  { view: app::grp_1s, duration: 1s }, { view: app::grp_10s, duration: 10s } ] } AS { \
		  FROM app::t WINDOW TUMBLING { total: math::sum(v) } BY { g } WITH { drop: 0s } }");
	let cells = || keyspace_keys(&db, "WINDOW_CELL");

	db.command(
		r#"INSERT app::t [{ id: 1, g: 1, v: 5, ts: "2026-01-01T00:00:00Z" },
		{ id: 2, g: 2, v: 6, ts: "2026-01-01T00:00:00Z" }]"#,
	);
	db.await_row_count_advancing("FROM app::grp_10s", 2, TIMEOUT);
	assert_eq!(db.await_value(2, TIMEOUT, cells), 2, "precondition: one cell per pair");

	db.command(r#"INSERT app::t [{ id: 3, g: 3, v: 7, ts: "2026-01-01T00:01:00Z" }]"#);
	db.await_row_count_advancing("FROM app::grp_10s", 3, TIMEOUT);

	assert_eq!(db.await_value(1, TIMEOUT, cells), 1, "only the pair that still trades may keep its cell");
}
