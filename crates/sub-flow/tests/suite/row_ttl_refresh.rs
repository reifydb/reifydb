// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(10);

fn events() -> TestDb {
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::events { id: int32, v: int32, ts: datetime } WITH { time: event(ts) }");
	db
}

fn count(db: &TestDb, filter: &str, expected: usize) -> usize {
	db.await_exact_row_count(&format!("FROM app::v FILTER {{ {filter} }}"), expected, TIMEOUT)
}

#[test]
fn a_timer_sees_a_row_refreshed_in_the_commit_before_it() {
	// A timer that reads an older snapshot than the refresh finds the old time and cuts a live row.
	let db = events();
	db.admin("CREATE DEFERRED VIEW app::v { id: int32, v: int32 } WITH { row: { ttl: 1h } } \
		 AS { FROM app::events | aggregate { v: math::max(v) } by { id } }");
	db.command("INSERT app::events [{ id: 1, v: 10, ts: '2026-01-01T00:00:00Z' }]");
	assert_eq!(count(&db, "id == 1", 1), 1, "row 1 must reach the view");

	db.command("INSERT app::events [{ id: 1, v: 11, ts: '2026-01-01T00:50:00Z' }]");
	db.command("INSERT app::events [{ id: 2, v: 20, ts: '2026-01-01T01:30:00Z' }]");
	assert_eq!(count(&db, "id == 2", 1), 1, "row 2 must reach the view");
	db.command("INSERT app::events [{ id: 3, v: 30, ts: '2026-01-01T01:40:00Z' }]");
	assert_eq!(count(&db, "id == 3", 1), 1, "row 3 must reach the view");
	assert_eq!(count(&db, "v == 11", 1), 1, "the refreshed row must survive its first expiry");

	db.command("INSERT app::events [{ id: 4, v: 40, ts: '2026-01-01T02:00:00Z' }]");
	assert_eq!(count(&db, "id == 1", 0), 0, "the refreshed row must expire at its new time");
	assert_eq!(count(&db, "id > 1", 3), 3, "rows inside their ttl must survive");
}

fn a_row_whose_key_changed_expires(create: &str) {
	let db = events();
	db.admin("call system::config::set('FLOW_AHEAD_MAX', duration::hours(6))");
	db.admin(create);
	db.command("INSERT app::events [{ id: 1, v: 10, ts: '2026-01-01T00:00:00Z' }]");
	assert_eq!(count(&db, "v == 10", 1), 1, "row 1 must reach the view");

	db.command("UPDATE app::events { v: 11 } FILTER { id == 1 }");
	assert_eq!(count(&db, "v == 11", 1), 1, "row 1 must move to its new key");

	db.command("INSERT app::events [{ id: 2, v: 20, ts: '2026-01-01T02:00:00Z' }]");
	assert_eq!(count(&db, "id == 1", 0), 0, "the moved row must expire");
	assert_eq!(count(&db, "id == 2", 1), 1, "the row inside its ttl must survive");
}

#[test]
fn a_series_row_whose_key_changed_still_expires() {
	// The old entry names the old key, so without an entry for the new key the row stays forever.
	a_row_whose_key_changed_expires(
		"CREATE DEFERRED SERIES VIEW app::v { id: int32, v: int32 } WITH { key: v, row: { ttl: 1h } } \
		 AS { FROM app::events | map { id, v } }",
	);
}

#[test]
fn a_sorted_table_row_whose_sort_key_changed_still_expires() {
	// The old entry names the old key, so without an entry for the new key the row stays forever.
	a_row_whose_key_changed_expires(
		"CREATE DEFERRED VIEW app::v { id: int32, v: int32 } WITH { row: { ttl: 1h } } \
		 AS { FROM app::events MAP { id, v } SORT { v } }",
	);
}
