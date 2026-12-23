// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::Path;

use reifydb::{SqliteConfig, WalMode};
use reifydb_core::interface::catalog::flow::FlowId;
use reifydb_store_operator::api::Checkpoints;
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_value::value::duration::Duration;

const TIMEOUT: Duration = Duration::from_seconds_const(15);

fn open(path: &Path) -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::default()))
		.with_flow(|f| f)
		.sqlite(SqliteConfig::new(path))
}

fn flow(db: &TestDb, name: &str) -> FlowId {
	let ids: Vec<u64> = db
		.query(&format!("FROM system::flows FILTER {{ name == '{name}' }}"))
		.iter()
		.flat_map(|frame| frame.rows())
		.map(|row| row.get::<u64>("id").unwrap().unwrap())
		.collect();
	assert_eq!(ids.len(), 1, "'{name}' must name exactly one flow: {ids:?}");
	FlowId(ids[0])
}

fn units(db: &TestDb) -> Vec<(FlowId, FlowId)> {
	let mut units: Vec<(FlowId, FlowId)> = db
		.query("FROM system::flow::units")
		.iter()
		.flat_map(|frame| frame.rows())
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

fn await_unit(db: &TestDb, names: &[&str]) {
	let head = flow(db, names[0]);
	let mut want: Vec<(FlowId, FlowId)> = names.iter().map(|name| (flow(db, name), head)).collect();
	want.sort_unstable();
	assert_eq!(db.await_value(want.clone(), TIMEOUT, || units(db)), want, "{names:?} must run as one unit");
}

fn counted(db: &TestDb) -> Vec<(i64, i32)> {
	db.query("FROM fr::c")
		.iter()
		.flat_map(|frame| frame.rows())
		.map(|row| (row.get::<i64>("n").unwrap().unwrap(), row.get::<i32>("total").unwrap().unwrap()))
		.collect()
}

fn recorded_head(db: &TestDb, name: &str) -> Option<FlowId> {
	let at = db.engine().operator_state().checkpoint_get(flow(db, name)).unwrap();
	at.unwrap_or_else(|| panic!("{name} must hold a checkpoint")).head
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
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	expiring_chain(&db);
	await_unit(&db, &["a", "b", "c"]);

	let a = Some(flow(&db, "a"));
	let want = [None, a, a];
	let got = db.await_value(want, TIMEOUT, || ["a", "b", "c"].map(|name| recorded_head(&db, name)));
	assert_eq!(got, want, "b and c must name a, and a must name nobody");
}
