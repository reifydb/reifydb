// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::retry::is_conflict;
use reifydb_model::{
	interface::catalog::object::ObjectId, key::partition::PartitionKey, partition::partition_of_exact_values,
};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{params, value::Value};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { region: utf8, v: int32 } WITH { partition: { by: { region } } }");
	t.command(r#"INSERT test::t [{ region: "us", v: 1 }, { region: "us", v: 2 }, { region: "eu", v: 10 }]"#);
	t
}

fn registered(t: &TestEngine, region: &str) -> bool {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	let table = catalog.find_table_by_name(&mut txn, namespace.id(), "t").unwrap().unwrap();
	let key = PartitionKey::new(
		ObjectId::Table(table.id),
		partition_of_exact_values(&[Value::Utf8(region.to_string())]).unwrap(),
	);
	txn.get(&[key.into()]).unwrap().pop().flatten().is_some()
}

fn open(t: &TestEngine, rql: &[&str]) -> CommandTransaction {
	let mut txn = t.begin_command(TestEngine::identity()).expect("begin command");
	for statement in rql {
		if let Some(error) = txn.rql(statement, params::Params::None).error {
			panic!("{statement} failed inside its transaction: {error:?}");
		}
	}
	txn
}

fn unchecked_bulk(t: &TestEngine, region: &str) {
	let mut builder = t.bulk_insert_unchecked(TestEngine::identity());
	builder.table("test::t").row(params! { region: region, v: 99i32 }).done();
	builder.execute().expect("the unchecked bulk commits");
}

#[test]
fn deleting_the_last_row_of_a_table_partition_removes_its_registry_row_until_it_is_written_again() {
	let t = engine();
	assert!(registered(&t, "us"), "a written partition must be registered");

	t.command(r#"DELETE test::t FILTER { region == "us" }"#);

	assert!(!registered(&t, "us"), "an emptied partition must lose its registry row");
	assert!(registered(&t, "eu"), "a partition the delete never touched must stay registered");

	t.command(r#"INSERT test::t [{ region: "us", v: 3 }]"#);
	assert!(registered(&t, "us"), "the next write must register the partition again");
}

#[test]
fn deleting_one_of_two_rows_keeps_the_table_partition_registered() {
	let t = engine();

	t.command("DELETE test::t FILTER { v == 1 }");

	assert!(registered(&t, "us"), "a partition that still holds a row must keep its registry row");
	assert_eq!(TestEngine::row_count(&t.query("FROM test::t")), 2, "only the filtered row may be gone");
}

#[test]
fn deleting_every_row_through_a_filter_removes_every_registry_row() {
	let t = engine();

	t.command("DELETE test::t FILTER { v > 0 }");

	assert!(!registered(&t, "us"), "a delete of everything must leave no registry row behind");
	assert!(!registered(&t, "eu"), "a delete of everything must leave no registry row behind");
}

#[test]
fn a_delete_that_empties_a_partition_conflicts_with_an_unchecked_bulk_insert_into_it() {
	let t = engine();
	let mut delete = open(&t, &[r#"DELETE test::t FILTER { region == "us" }"#]);
	unchecked_bulk(&t, "us");

	let error =
		delete.commit().expect_err("the delete saw the partition empty and must not remove its registry row");

	assert!(is_conflict(&error), "the delete must fail as a conflict so it can retry, got {error:?}");
	assert!(registered(&t, "us"), "the partition the bulk wrote into must still be registered");
}

#[test]
fn a_delete_in_one_partition_commits_beside_an_unchecked_bulk_insert_into_another() {
	let t = engine();
	let mut delete = open(&t, &[r#"DELETE test::t FILTER { region == "us" }"#]);
	unchecked_bulk(&t, "eu");

	delete.commit().expect("a write into another partition must not block the delete");

	assert!(!registered(&t, "us"), "the emptied partition must lose its registry row");
	assert!(registered(&t, "eu"), "the partition the bulk wrote into must stay registered");
}
