// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::command::CommandTransaction;
use reifydb_value::params::Params;

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(
		"CREATE TABLE test::p { id: int32, tenant: Option(int32), v: int32 } WITH { partition: { by: { tenant } } }",
	);
	t.command(
		"INSERT test::p [{ id: 1, tenant: 5, v: 10 }, { id: 2, tenant: 7, v: 20 }, { id: 3, tenant: none, v: 30 }, \
		 { id: 4, tenant: 5, v: 40 }]",
	);
	t
}

fn open(t: &TestEngine, rql: &str) -> CommandTransaction {
	let mut txn = t.begin_command(TestEngine::identity()).expect("begin command");
	if let Some(error) = txn.rql(rql, Params::None).error {
		panic!("{rql} failed inside its transaction: {error:?}");
	}
	txn
}

fn values(t: &TestEngine) -> Vec<(i32, i32)> {
	let mut rows: Vec<(i32, i32)> = t
		.query("FROM test::p MAP { id, v }")
		.iter()
		.flat_map(|f| f.rows())
		.map(|row| (row.get::<i32>("id").unwrap().unwrap(), row.get::<i32>("v").unwrap().unwrap()))
		.collect();
	rows.sort();
	rows
}

#[test]
fn a_filter_on_an_optional_partition_column_returns_only_that_partition_and_no_none_rows() {
	// a none tenant read as a match, or a pruned scan reading another partition, would add rows here.
	let t = engine();
	let mut ids: Vec<i32> = t
		.query("FROM test::p FILTER { tenant == 5 } MAP { id }")
		.iter()
		.flat_map(|f| f.rows())
		.map(|row| row.get::<i32>("id").unwrap().unwrap())
		.collect();
	ids.sort();
	assert_eq!(ids, vec![1, 4]);
}

#[test]
fn an_update_on_an_optional_partition_does_not_conflict_with_writes_to_other_partitions_or_none_rows() {
	// only a scan that reads just the tenant 5 partition can commit past concurrent writes to tenant 7 and none.
	let t = engine();
	let mut update = open(&t, "UPDATE test::p { v: 0 } FILTER { tenant == 5 }");
	t.command("UPDATE test::p { v: 99 } FILTER { id == 2 }");
	t.command("UPDATE test::p { v: 98 } FILTER { id == 3 }");
	update.commit().expect("the update read only tenant 5, so writes to tenant 7 and none must not conflict");
	assert_eq!(values(&t), vec![(1, 0), (2, 99), (3, 98), (4, 0)]);
}

#[test]
fn an_update_on_an_optional_partition_still_conflicts_with_a_write_to_that_partition() {
	// pruning must narrow the read set, never drop the partition the update really read.
	let t = engine();
	let mut update = open(&t, "UPDATE test::p { v: 0 } FILTER { tenant == 5 }");
	t.command("UPDATE test::p { v: 99 } FILTER { id == 4 }");
	assert!(update.commit().is_err(), "a concurrent write to a tenant 5 row must conflict");
	assert_eq!(values(&t), vec![(1, 10), (2, 20), (3, 30), (4, 99)]);
}
