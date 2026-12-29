// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, time::Instant};

use reifydb::{ConfigKey, SqliteConfig, Value, value::value::duration::Duration};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*, tempdir::temp_dir};
use rusqlite::Connection;

const SETTLE: Duration = Duration::from_seconds_const(30);
const NEVER: Duration = Duration::from_seconds_const(3_600);
const SLOW_SECONDS: f64 = 12.0;

const COUNT_TO: &str = "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ";

fn open(root: &Path) -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_configs([
			(ConfigKey::MultiFlushInterval, Value::Duration(NEVER)),
			(ConfigKey::OperatorBufferFlushEvery, Value::Duration(NEVER)),
		])
		.with_flow(|f| f)
		.sqlite(SqliteConfig::new(root.join("db.reifydb")))
}

fn totals(db: &TestDb) -> Vec<String> {
	let mut out: Vec<String> = db
		.query("from test::agg")
		.iter()
		.flat_map(|result_set| column_values(result_set, "n"))
		.map(|value| value.to_string())
		.collect();
	out.sort();
	out
}

fn slow_the_next_operator_write(operator_db: &Path) {
	// The work is sized on this machine, otherwise a fast one finishes inside a fixed limit and the test proves
	// nothing.
	let conn = Connection::open(operator_db).unwrap();
	let sample = 2_000_000u64;
	let started = Instant::now();
	conn.query_row(&format!("{COUNT_TO}{sample}) SELECT count(*) FROM n"), [], |row| row.get::<_, i64>(0)).unwrap();
	let steps = (sample as f64 * SLOW_SECONDS / started.elapsed().as_secs_f64()) as u64;
	conn.execute_batch(&format!("CREATE TABLE slowed (steps INTEGER);
		 CREATE TRIGGER slow AFTER INSERT ON operator_state WHEN NOT EXISTS (SELECT 1 FROM slowed)
		 BEGIN INSERT INTO slowed SELECT count(*) FROM ({COUNT_TO}{steps}) SELECT i FROM n); END;"))
		.unwrap();
}

fn slowed(operator_db: &Path) -> bool {
	Connection::open(operator_db)
		.unwrap()
		.query_row("SELECT count(*) FROM slowed", [], |row| row.get::<_, i64>(0))
		.unwrap() == 1
}

mod slow_tests {
	use super::*;

	#[test]
	fn a_stop_waits_for_an_operator_flush_however_long_it_takes() {
		// A stop that gives up on a slow flush ends as a crash although every row is written.
		temp_dir(|dir| {
		let operator_db = dir.join("db").join("operator.db");
		let mut db = open(dir);
		db.admin("create namespace test");
		db.admin("create table test::a { id: int32, g: int32 }");
		db.admin(
			"create deferred view test::agg { g: int32, n: int64 } as { from test::a | aggregate { n: math::count(id) } by { g } }",
		);
		for id in 0..30 {
			db.command(&format!("insert test::a [{{ id: {id}, g: {} }}]", id % 3));
		}
		db.await_all_flows_advancing(SETTLE);
		slow_the_next_operator_write(&operator_db);

		let started = Instant::now();
		db.stop();
		let took = started.elapsed();

		assert!(slowed(&operator_db), "precondition: the stop wrote no operator rows");
		assert!(took.as_secs() >= 7, "precondition: the flush was not slow, the stop took {took:?}");
		drop(db);

		let db = open(dir);
		db.command("insert test::a [{ id: 30, g: 0 }]");
		db.await_all_flows_advancing(SETTLE);
		assert_eq!(totals(&db), ["10", "10", "11"], "the view must go on from the state the stop wrote");
		Ok(())
	})
	.unwrap();
	}
}
