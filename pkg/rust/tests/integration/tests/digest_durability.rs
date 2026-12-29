// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{ResultSet, Value};
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*, tempdir::temp_dir};

const AGGREGATE: &str = "from test::src | aggregate { d: stats::digest(v, 0.01) } by { k }";

const PERCENTILES: &str = "from test::t | sort { k } | map { k, d, p: stats::approx_percentile(d, 0.99) }";

fn populate(db: &TestDb) {
	db.admin("create namespace test");
	db.admin("create table test::src { k: int32, v: float64 }");
	let rows: Vec<String> = (0..400)
		.map(|i| {
			let magnitude = 1.02f64.powi(i % 250);
			let v = if i % 5 == 0 {
				-magnitude
			} else {
				magnitude
			};
			format!("{{ k: {}, v: {v} }}", i % 3)
		})
		.collect();
	db.command(&format!("insert test::src [{}]", rows.join(", ")));
	db.admin("create table test::t { k: int32, d: digest(float64, 0.01) }");
	db.command(&format!("let $agg = {AGGREGATE}; insert test::t $agg"));
}

fn columns(result_sets: &[ResultSet]) -> (Vec<Value>, Vec<Value>, Vec<Value>) {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	(column_values(&result_sets[0], "k"), column_values(&result_sets[0], "d"), column_values(&result_sets[0], "p"))
}

#[test]
fn a_stored_digest_gives_the_same_percentile_after_a_reopen() {
	// A digest that did not reach the persistent tier byte for byte would move p99 after a restart.
	temp_dir(|dir| {
		let path = dir.join("digest_reopen.reifydb");

		let before = {
			let mut db = TestDb::builder().running_clock().sqlite_at(&path);
			populate(&db);
			let before = columns(&db.query(PERCENTILES));
			assert_eq!(before.0.len(), 3, "precondition: one stored digest per key");
			assert!(
				before.2.iter().all(|p| matches!(p, Value::Float64(_))),
				"precondition: every stored digest yields a percentile, got {:?}",
				before.2
			);
			db.stop();
			before
		};

		let mut db = TestDb::builder().running_clock().sqlite_at(&path);
		let after = columns(&db.query(PERCENTILES));
		assert_eq!(after, before);
		db.stop();
		Ok(())
	})
	.unwrap();
}
