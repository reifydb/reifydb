// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_model::interface::catalog::series::SeriesPartitionMetadata;
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{params, value::partition::Partition};

const CONFLICT: &str = "TXN_001";

fn engine(create: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(create);
	t
}

fn series() -> TestEngine {
	let t = engine("CREATE SERIES test::s { k: int64, v: int32 } WITH { key: k }");
	t.command("INSERT test::s [{ k: 1, v: 10 }, { k: 2, v: 20 }, { k: 3, v: 30 }]");
	t
}

fn full_ring() -> TestEngine {
	let t = engine("CREATE RINGBUFFER test::s { n: int32 } WITH { capacity: 10 }");
	let rows: Vec<String> = (1..=10).map(|n| format!("{{ n: {n} }}")).collect();
	t.command(&format!("INSERT test::s [{}]", rows.join(", ")));
	t
}

fn regions() -> TestEngine {
	let t = engine(
		"CREATE RINGBUFFER test::s { region: utf8, n: int32 } WITH { capacity: 4, partition: { by: { region } } }",
	);
	t.command(r#"INSERT test::s [{ region: "us", n: 1 }, { region: "us", n: 2 }, { region: "eu", n: 100 }]"#);
	t
}

fn open(t: &TestEngine, rql: &str) -> CommandTransaction {
	let mut txn = t.begin_command(TestEngine::identity()).expect("begin command");
	if let Some(error) = txn.rql(rql, params::Params::None).error {
		panic!("{rql} failed inside its transaction: {error:?}");
	}
	txn
}

fn series_metadata(t: &TestEngine) -> SeriesPartitionMetadata {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	let series = catalog.find_series_by_name(&mut txn, namespace.id(), "s").unwrap().unwrap();
	catalog.find_series_metadata(&mut txn, series.id, &[Partition::default()]).unwrap().pop().flatten().unwrap()
}

fn ring_count(t: &TestEngine) -> u64 {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	let ring = catalog.find_ringbuffer_by_name(&mut txn, namespace.id(), "s").unwrap().unwrap();
	catalog.list_ringbuffer_partitions(&mut txn, ring.id.into()).unwrap().iter().map(|p| p.metadata.count).sum()
}

fn numbers(t: &TestEngine, rql: &str) -> Vec<i32> {
	let result_sets = t.query(rql);
	let mut found: Vec<i32> = result_sets
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| row.get::<i32>("n").unwrap().unwrap())
		.collect();
	found.sort_unstable();
	found
}

fn row_numbers(t: &TestEngine) -> BTreeSet<String> {
	let result_sets = t.query("FROM test::s | MAP { r: #rownum }");
	result_sets
		.iter()
		.flat_map(|result_set| result_set.to_rows())
		.flatten()
		.map(|(_, value)| value.to_string())
		.collect()
}

#[test]
fn two_open_series_inserts_with_given_keys_both_commit() {
	// If the second writer lost here, a writer that never pauses would starve every other writer of the series.
	let t = series();
	let mut first = open(&t, "INSERT test::s [{ k: 9, v: 90 }]");
	let mut second = open(&t, "INSERT test::s [{ k: 0, v: 0 }, { k: 5, v: 50 }]");

	first.commit().expect("the first insert commits");
	second.commit().expect("the second insert commits on top of it");

	let after = series_metadata(&t);
	assert_eq!((after.row_count, after.oldest_key, after.newest_key), (6, 0, 9));
	assert_eq!(row_numbers(&t).len(), 6, "every stored row must keep its own row number");
}

#[test]
fn two_open_series_inserts_that_generate_keys_never_store_one_key_twice() {
	// A generated key comes from the newest key read, so merging both would overwrite the first writer's row.
	let t = series();
	let mut first = open(&t, "INSERT test::s [{ v: 40 }]");
	let mut second = open(&t, "INSERT test::s [{ v: 50 }]");

	first.commit().expect("the first insert commits");
	let error = second.commit().expect_err("the second insert used the same key");

	assert_eq!(error.0.code, CONFLICT);
	assert_eq!(series_metadata(&t).row_count, 4);
	assert_eq!(TestEngine::row_count(&t.query("FROM test::s")), 4);
}

#[test]
fn an_insert_into_a_series_dropped_meanwhile_never_commits() {
	// A count started afresh here would leave rows and metadata that no catalog entry owns.
	let t = series();
	let mut insert = open(&t, "INSERT test::s [{ k: 4, v: 40 }]");
	t.admin("DROP SERIES test::s");

	let error = insert.commit().expect_err("the series is gone");

	assert_eq!(error.0.code, CONFLICT);
}

#[test]
fn an_insert_into_a_ring_dropped_meanwhile_never_commits() {
	// A count started afresh here would leave rows and metadata that no catalog entry owns.
	let t = full_ring();
	t.command("DELETE test::s FILTER { n <= 5 }");
	let mut insert = open(&t, "INSERT test::s [{ n: 11 }]");
	t.admin("DROP RINGBUFFER test::s");

	let error = insert.commit().expect_err("the ring is gone");

	assert_eq!(error.0.code, CONFLICT);
}

#[test]
fn two_open_ring_inserts_that_both_fit_both_commit() {
	// If the second writer lost here, a writer that never pauses would starve expiry of the same ring.
	let t = full_ring();
	t.command("DELETE test::s FILTER { n <= 5 }");
	let mut first = open(&t, "INSERT test::s [{ n: 11 }, { n: 12 }]");
	let mut second = open(&t, "INSERT test::s [{ n: 13 }]");

	first.commit().expect("the first insert commits");
	second.commit().expect("the second insert commits on top of it");

	assert_eq!(numbers(&t, "FROM test::s"), [6, 7, 8, 9, 10, 11, 12, 13]);
	assert_eq!(ring_count(&t), 8);
}

#[test]
fn ring_inserts_that_fit_alone_but_not_together_never_overfill_the_ring() {
	// Each writer saw room for its rows; adding both counts would store more rows than the capacity allows.
	let t = full_ring();
	t.command("DELETE test::s FILTER { n <= 3 }");
	let mut first = open(&t, "INSERT test::s [{ n: 11 }, { n: 12 }]");
	let mut second = open(&t, "INSERT test::s [{ n: 13 }, { n: 14 }]");

	first.commit().expect("the first insert commits");
	let error = second.commit().expect_err("the second insert no longer fits");

	assert_eq!(error.0.code, CONFLICT);
	assert_eq!(ring_count(&t), 9);
	assert_eq!(numbers(&t, "FROM test::s"), [4, 5, 6, 7, 8, 9, 10, 11, 12]);
}

#[test]
fn a_full_ring_insert_never_pushes_out_rows_a_racing_delete_made_room_for() {
	// The insert chose rows 1 and 2 to push out of a full ring; after the delete there is room, so losing them
	// would destroy rows no serial order removes.
	let t = full_ring();
	let mut insert = open(&t, "INSERT test::s [{ n: 11 }, { n: 12 }]");
	t.command("DELETE test::s FILTER { n >= 6 }");

	let error = insert.commit().expect_err("the pushed out rows were chosen on an outdated count");

	assert_eq!(error.0.code, CONFLICT);
	assert_eq!(numbers(&t, "FROM test::s"), [1, 2, 3, 4, 5]);
	assert_eq!(ring_count(&t), 5);
}

#[test]
fn two_open_inserts_into_a_full_ring_never_push_out_the_same_row() {
	// Both writers picked row 1 to push out, so committing both would leave eleven rows in a ring of ten.
	let t = full_ring();
	let mut first = open(&t, "INSERT test::s [{ n: 11 }]");
	let mut second = open(&t, "INSERT test::s [{ n: 12 }]");

	first.commit().expect("the first insert commits");
	let error = second.commit().expect_err("the second insert pushed out a row that is gone");

	assert_eq!(error.0.code, CONFLICT);
	assert_eq!(numbers(&t, "FROM test::s"), [2, 3, 4, 5, 6, 7, 8, 9, 10, 11]);
	assert_eq!(ring_count(&t), 10);
}

#[test]
fn an_insert_into_a_ring_partition_emptied_meanwhile_stays_readable() {
	// The delete removes the partition's metadata; an insert that kept the old count or lost the partition would
	// store a row no scan reaches.
	let t = regions();
	let mut insert = open(&t, r#"INSERT test::s [{ region: "us", n: 3 }]"#);
	t.command(r#"DELETE test::s FILTER { region == "us" }"#);

	let committed = insert.commit();

	let us = numbers(&t, r#"FROM test::s FILTER { region == "us" }"#);
	match committed {
		Ok(_) => assert_eq!(us, [3]),
		Err(error) => {
			assert_eq!(error.0.code, CONFLICT);
			assert!(us.is_empty(), "a refused insert must store nothing, got {us:?}");
		}
	}
	assert_eq!(ring_count(&t) as usize, numbers(&t, "FROM test::s").len());
}

#[test]
fn a_delete_that_empties_a_ring_partition_never_hides_a_row_inserted_meanwhile() {
	// The delete saw an empty partition and drops its marker; the row that arrived first must stay readable.
	let t = regions();
	let mut delete = open(&t, r#"DELETE test::s FILTER { region == "us" }"#);
	t.command(r#"INSERT test::s [{ region: "us", n: 3 }]"#);

	let committed = delete.commit();

	let us = numbers(&t, r#"FROM test::s FILTER { region == "us" }"#);
	match committed {
		Ok(_) => assert_eq!(us, [3]),
		Err(error) => {
			assert_eq!(error.0.code, CONFLICT);
			assert_eq!(us, [1, 2, 3]);
		}
	}
	assert_eq!(ring_count(&t) as usize, numbers(&t, "FROM test::s").len());
}
