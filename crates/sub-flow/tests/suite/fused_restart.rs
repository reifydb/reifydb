// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use reifydb::{SqliteConfig, WalMode};
use reifydb_core::interface::operator::FlowCheckpoint;
use reifydb_model::{common::CommitVersion, interface::catalog::flow::FlowId};
use reifydb_runtime::context::clock::MockClock;
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(15);

const CLOCK_START_MS: u64 = 1_000_000;
const CLOCK_STEP_MS: u64 = 50;

fn open(path: &Path) -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::default()))
		.with_flow(|f| f)
		.sqlite(SqliteConfig::new(path))
}

fn open_at(path: &Path, clock: &MockClock) -> TestDb {
	TestDb::builder()
		.mock_clock(clock.clone())
		.with_wal(|wal| wal.mode(WalMode::default()))
		.with_flow(|f| f)
		.sqlite(SqliteConfig::new(path))
}

fn with_flows_offline(path: &Path, change: impl FnOnce(&TestDb)) -> CommitVersion {
	let mut db = TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::default()))
		.flow_offline()
		.sqlite(SqliteConfig::new(path));
	change(&db);
	let last = db.engine().current_version().unwrap();
	db.poll_until(|| (db.engine().commit_released() >= last).then_some(()), TIMEOUT)
		.expect("the last write was never released before the stop");
	db.stop();
	last
}

fn flow(db: &TestDb, name: &str) -> FlowId {
	let ids: Vec<u64> = db
		.query(&format!("FROM system::flows FILTER {{ name == '{name}' }}"))
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| row.get::<u64>("id").unwrap().unwrap())
		.collect();
	assert_eq!(ids.len(), 1, "'{name}' must name exactly one flow: {ids:?}");
	FlowId(ids[0])
}

fn units(db: &TestDb) -> Vec<(FlowId, FlowId)> {
	let mut units: Vec<(FlowId, FlowId)> = db
		.query("FROM system::flow::units")
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| {
			(
				FlowId(row.get::<u64>("flow_id").unwrap().unwrap()),
				FlowId(row.get::<u64>("unit").unwrap().unwrap()),
			)
		})
		.collect();
	units.sort_unstable();
	units
}

fn one_unit(db: &TestDb, names: &[&str]) -> Vec<(FlowId, FlowId)> {
	let head = flow(db, names[0]);
	let mut unit: Vec<(FlowId, FlowId)> = names.iter().map(|name| (flow(db, name), head)).collect();
	unit.sort_unstable();
	unit
}

fn await_unit(db: &TestDb, names: &[&str]) {
	let want = one_unit(db, names);
	assert_eq!(db.await_value(want.clone(), TIMEOUT, || units(db)), want, "{names:?} must run as one unit");
}

fn await_join_then_stop_the_clock(db: &TestDb, clock: &MockClock, names: &[&str]) {
	// The periodic checkpoint also writes the head, so a running clock would hide a join nobody recorded.
	let want = one_unit(db, names);
	let got = db.await_value(want.clone(), TIMEOUT, || {
		clock.advance_millis(CLOCK_STEP_MS);
		units(db)
	});
	assert_eq!(got, want, "{names:?} must join into one unit");
}

fn counted(db: &TestDb) -> Vec<(i64, i32)> {
	db.query("FROM fr::c")
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| (row.get::<i64>("n").unwrap().unwrap(), row.get::<i32>("total").unwrap().unwrap()))
		.collect()
}

fn checkpoint(db: &TestDb, name: &str) -> FlowCheckpoint {
	let at = db.engine().operator_state().checkpoint_get(flow(db, name)).unwrap();
	at.unwrap_or_else(|| panic!("{name} must hold a checkpoint"))
}

fn recorded_head(db: &TestDb, name: &str) -> Option<FlowId> {
	checkpoint(db, name).head
}

fn assert_b_and_c_name_a(db: &TestDb) {
	let a = Some(flow(db, "a"));
	let want = [None, a, a];
	let got = db.await_value(want, TIMEOUT, || ["a", "b", "c"].map(|name| recorded_head(db, name)));
	assert_eq!(got, want, "b and c must name a, and a must name nobody");
}

fn expiring_chain(db: &TestDb) {
	db.admin("CREATE NAMESPACE fr");
	db.admin("CREATE TABLE fr::src { id: int32, g: int32, v: int32, ts: datetime } WITH { time: event(ts) }");
	db.admin("CREATE DEFERRED VIEW fr::a { id: int32, g: int32, v: int32 } \
		 WITH { row: { ttl: 1h }, eviction: { ttl: visible } } AS { FROM fr::src | map { id: id, g: g, v: v } }");
	db.admin("CREATE DEFERRED VIEW fr::b { id: int32, g: int32, v: int32 } AS { FROM fr::a | filter { v > 0 } }");
	db.admin("CREATE DEFERRED VIEW fr::c { g: int32, n: int64, total: int32 } \
		 AS { FROM fr::b | aggregate { n: math::count(id), total: math::sum(v) } by { g } }");
}

fn expire_the_first_of_two_rows(db: &TestDb) {
	db.admin("call system::config::set('FLOW_AHEAD_MAX', duration::hours(6))");
	db.command("INSERT fr::src [{ id: 1, g: 1, v: 10, ts: '2026-01-01T00:00:00Z' }]");
	let first = vec![(1, 10)];
	assert_eq!(
		db.await_value(first.clone(), TIMEOUT, || counted(db)),
		first,
		"precondition: the first row is counted"
	);
	db.command("INSERT fr::src [{ id: 2, g: 1, v: 20, ts: '2026-01-01T02:00:00Z' }]");
	let second = vec![(1, 20)];
	assert_eq!(
		db.await_value(second.clone(), TIMEOUT, || counted(db)),
		second,
		"precondition: the first row expired"
	);
}

fn assert_the_expiry_stays_applied_once(db: &TestDb) {
	db.await_all_flows_advancing(TIMEOUT);
	assert_eq!(counted(db), vec![(1, 20)], "the second row is still alive and must stay counted");
}

#[test]
fn a_unit_whose_middle_view_got_a_second_reader_applies_an_expiry_once_across_a_restart() {
	// Started apart, the last member reads from the log a delete it already applied inside the unit.
	temp_dir(|dir| {
		let path = dir.join("fused_restart_second_reader.reifydb");
		{
			let mut db = open(&path);
			expiring_chain(&db);
			await_unit(&db, &["a", "b", "c"]);
			db.admin("CREATE DEFERRED VIEW fr::side { id: int32, v: int32 } \
				 AS { FROM fr::b | filter { v > 0 } | map { id: id, v: v } }");
			db.await_all_flows_advancing(TIMEOUT);
			expire_the_first_of_two_rows(&db);
			db.stop();
		}
		let mut db = open(&path);
		assert_the_expiry_stays_applied_once(&db);
		await_unit(&db, &["a", "b", "c"]);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_unit_applies_an_expiry_once_across_a_restart() {
	// A fused unit that comes back apart applies the delete a second time.
	temp_dir(|dir| {
		let path = dir.join("fused_restart_unit.reifydb");
		{
			let mut db = open(&path);
			expiring_chain(&db);
			await_unit(&db, &["a", "b", "c"]);
			expire_the_first_of_two_rows(&db);
			db.stop();
		}
		let mut db = open(&path);
		assert_the_expiry_stays_applied_once(&db);
		await_unit(&db, &["a", "b", "c"]);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_join_is_recorded_before_anything_else_is_written() {
	// Waiting for the next write leaves a gap in which a crash forgets the join.
	let clock = MockClock::from_millis(CLOCK_START_MS);
	let db = TestDb::builder().mock_clock(clock.clone()).with_flow(|f| f).memory();
	expiring_chain(&db);
	db.await_all_flows_advancing(TIMEOUT);

	await_join_then_stop_the_clock(&db, &clock, &["a", "b", "c"]);

	assert_b_and_c_name_a(&db);
}

#[test]
fn a_backfill_records_the_unit_it_ran_as() {
	// Without the head a crash right after the backfill starts the unit apart.
	temp_dir(|dir| {
		let path = dir.join("fused_restart_backfill.reifydb");
		with_flows_offline(&path, expiring_chain);
		let mut db = open_at(&path, &MockClock::from_millis(CLOCK_START_MS));
		db.await_all_flows(TIMEOUT);

		await_unit(&db, &["a", "b", "c"]);
		assert_b_and_c_name_a(&db);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn flows_that_start_apart_join_only_after_reading_everything_before_the_start() {
	// Joined at the old checkpoint, a member never reads a tick commit its parent made before the stop.
	temp_dir(|dir| {
		let path = dir.join("fused_restart_apart.reifydb");
		with_flows_offline(&path, expiring_chain);
		{
			let mut db = open(&path);
			await_unit(&db, &["a", "b", "c"]);
			db.await_all_flows_advancing(TIMEOUT);
			db.stop();
		}
		let before_the_start = with_flows_offline(&path, |db| {
			for name in ["b", "c"] {
				let apart = FlowCheckpoint {
					head: None,
					..checkpoint(db, name)
				};
				db.engine().operator_state().checkpoint_set(flow(db, name), apart).unwrap();
			}
			db.admin("CREATE TABLE fr::other { id: int32 }");
			db.command("INSERT fr::other [{ id: 1 }]");
		});
		let clock = MockClock::from_millis(CLOCK_START_MS);
		let mut db = open_at(&path, &clock);

		await_join_then_stop_the_clock(&db, &clock, &["a", "b", "c"]);

		assert_b_and_c_name_a(&db);
		for name in ["b", "c"] {
			let joined_at = checkpoint(&db, name).version;
			assert!(
				joined_at >= before_the_start,
				"{name} joined at {joined_at:?} without reading up to {before_the_start:?}"
			);
		}
		db.stop();
		Ok(())
	})
	.unwrap();
}
