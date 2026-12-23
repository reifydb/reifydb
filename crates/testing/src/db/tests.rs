// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::{clock::Clock, rng::Rng};
use crate::seed::Seeds;
use reifydb_value::value::{datetime::DateTime, duration::Duration as ValueDuration};

use super::TestDb;
use reifydb::WithSubsystem;

const SEEDS: Seeds = Seeds {
	workload: 7,
	schedule: 9,
};

fn flow_db() -> TestDb {
	// A deferred view only fills when actors run, so a wait that does not run them never sees its rows.
	let db = TestDb::builder().with_flow(|flow| flow).memory();
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE TABLE test::src { id: int32 }");
	db.admin("CREATE DEFERRED VIEW test::v { id: int32 } AS { FROM test::src }");
	db
}

fn mock_now(db: &TestDb) -> DateTime {
	// Reads the database's own mock clock, the one the waits are allowed to move.
	db.mock_clock().now()
}

#[test]
fn seeds_set_the_runtime_rng_of_seeded_and_the_schedule() {
	// seeds() must seed exactly as seeded(workload) does, or a fixed-seed test and a seed-loop test diverge.
	let config = TestDb::builder().seeds(SEEDS).runtime_config();
	assert_eq!(config.rng.bytes_16(), Rng::seeded(SEEDS.workload).bytes_16());
	assert_eq!(config.schedule, Some(SEEDS.schedule));
}

#[cfg(not(reifydb_dst))]
#[test]
fn on_real_threads_a_running_clock_is_the_real_clock() {
	// The real build must keep the clock it had before the rename.
	let config = TestDb::builder().running_clock().runtime_config();
	assert!(matches!(config.clock, Clock::Real), "a running clock on real threads is the real clock");
}

#[cfg(reifydb_dst)]
#[test]
fn under_dst_a_running_clock_is_a_mock_clock() {
	// The dst actor system panics on a real clock, so a running clock must become a mock one there.
	let config = TestDb::builder().running_clock().runtime_config();
	assert!(matches!(config.clock, Clock::Mock(_)), "a running clock under dst is a mock clock");
}

#[test]
fn await_row_count_runs_the_actors_until_a_deferred_view_has_its_rows() {
	// The view fills only through the flow actors, so this passes only if the wait lets them run.
	let db = flow_db();
	db.command("INSERT test::src [{ id: 1 }, { id: 2 }]");
	assert_eq!(db.await_row_count_advancing("FROM test::v", 2, ValueDuration::from_seconds(5).unwrap()), 2);
}

#[test]
fn await_row_count_moves_the_mock_clock_while_it_waits() {
	// Timers on the mock clock fire only because this wait moves time; a wait that stops moving it hangs them.
	let db = flow_db();
	let before = mock_now(&db);
	let got = db.await_row_count_advancing("FROM test::v", 1, ValueDuration::from_milliseconds(100).unwrap());
	assert_eq!(got, 0);
	assert!(mock_now(&db) > before, "the wait must have moved the mock clock");
}

#[test]
fn await_value_and_poll_until_never_move_the_mock_clock() {
	// These waits promise no time passes; moving it would close windows the test means to keep open.
	let db = flow_db();
	let before = mock_now(&db);
	assert_eq!(db.await_value(1, ValueDuration::from_milliseconds(100).unwrap(), || 0), 0);
	assert_eq!(db.poll_until(|| None::<()>, ValueDuration::from_milliseconds(100).unwrap()), None);
	assert_eq!(mock_now(&db), before);
}

#[test]
fn idle_for_lets_the_actors_run_through_the_window() {
	// A window that runs nothing proves nothing: the view must fill while the test only waits.
	let db = flow_db();
	db.command("INSERT test::src [{ id: 1 }, { id: 2 }]");
	db.idle_for_advancing(ValueDuration::from_seconds(1).unwrap());
	assert_eq!(db.row_count("FROM test::v"), 2, "the flow actors must have run during the window");
}

#[cfg(not(reifydb_dst))]
#[test]
fn on_real_threads_idle_for_lasts_at_least_the_window() {
	// A window cut short lets a test claim nothing happened before the thing had time to happen.
	let db = flow_db();
	let start = Clock::Real.instant();
	db.idle_for_advancing(ValueDuration::from_milliseconds(200).unwrap());
	assert!(
		Clock::Real.instant() >= start + ValueDuration::from_milliseconds(200).unwrap(),
		"the window was cut short"
	);
}

#[test]
fn poll_until_runs_the_actors_before_it_probes() {
	// The probe reads only the view, so it turns true only if poll_until let the flow actors run.
	let db = flow_db();
	db.command("INSERT test::src [{ id: 1 }]");
	let rows = db.poll_until(
		|| {
			let rows = db.row_count("FROM test::v");
			(rows == 1).then_some(rows)
		},
		ValueDuration::from_seconds(5).unwrap(),
	);
	assert_eq!(rows, Some(1));
}
