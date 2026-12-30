// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_model::interface::catalog::series::SeriesPartitionMetadata;
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{params, value::partition::Partition};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { k: int64, v: int32 } WITH { key: k }");
	t.command("INSERT test::s [{ k: 1, v: 10 }, { k: 2, v: 20 }, { k: 3, v: 30 }]");
	t
}

fn metadata(t: &TestEngine) -> SeriesPartitionMetadata {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	let series = catalog.find_series_by_name(&mut txn, namespace.id(), "s").unwrap().unwrap();
	catalog.find_series_metadata(&mut txn, series.id, &[Partition::default()]).unwrap().pop().flatten().unwrap()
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

fn open(t: &TestEngine, rql: &[&str]) -> CommandTransaction {
	let mut txn = t.begin_command(TestEngine::identity()).expect("begin command");
	for statement in rql {
		if let Some(error) = txn.rql(statement, params::Params::None).error {
			panic!("{statement} failed inside its transaction: {error:?}");
		}
	}
	txn
}

fn bulk(t: &TestEngine) {
	let mut builder = t.bulk_insert(TestEngine::identity());
	builder.series("test::s")
		.rows([params! { k: 4, v: 40 }, params! { k: 5, v: 50 }, params! { k: 6, v: 60 }])
		.done();
	builder.execute().expect("the bulk commits");
}

#[test]
fn a_delete_racing_a_bulk_conflicts_and_its_retry_keeps_the_bulk_rows_in_the_metadata() {
	// A delete that commits over the bulk would store counts and a key range that miss the bulk rows.
	let t = engine();
	let mut delete = open(&t, &["DELETE test::s FILTER { k == 2 }"]);
	bulk(&t);
	let loaded = metadata(&t);

	let error = delete.commit().expect_err("the delete conflicts");
	assert_eq!(error.0.code, "TXN_001");
	assert_eq!(metadata(&t), loaded, "the refused delete must leave the metadata alone");
	t.command("DELETE test::s FILTER { k == 2 }");

	let after = metadata(&t);
	assert_eq!(after.row_count, 5);
	assert_eq!((after.oldest_key, after.newest_key), (1, 6));
	assert_eq!(after.last_write_at, loaded.last_write_at);
	assert_eq!((after.dirty_from_key, after.dirty_to_key), (1, 7));
}

#[test]
fn a_delete_that_empties_its_snapshot_racing_a_bulk_keeps_the_bulk_key_range() {
	// The delete saw every row go, but the bulk rows are still stored; resetting the key range would let a
	// generated key restart below them.
	let t = engine();
	let mut delete = open(&t, &["DELETE test::s FILTER { k <= 3 }"]);
	bulk(&t);

	delete.commit().expect("the delete commits");

	let after = metadata(&t);
	assert_eq!(after.row_count, 3);
	assert_eq!((after.oldest_key, after.newest_key), (1, 6));
}

#[test]
fn a_delete_that_empties_the_series_resets_its_key_range_and_never_reuses_a_row_number() {
	// Row numbers are never reused, so emptying the series must clear the key range only.
	let t = engine();
	let used = row_numbers(&t);

	t.command("DELETE test::s FILTER { k <= 3 }");

	let after = metadata(&t);
	assert_eq!(after.row_count, 0);
	assert_eq!((after.oldest_key, after.newest_key), (0, 0));
	assert_eq!((after.dirty_from_key, after.dirty_to_key), (1, 4));
	t.command("INSERT test::s [{ k: 4, v: 40 }]");
	assert!(row_numbers(&t).is_disjoint(&used), "a deleted row's number was handed out again");
}

#[test]
fn two_deletes_in_one_transaction_racing_a_bulk_conflict_and_both_count_on_the_retry() {
	// Each delete takes its own rows away; counting only the last one would leave a deleted row counted.
	let t = engine();
	let mut delete = open(&t, &["DELETE test::s FILTER { k == 1 }", "DELETE test::s FILTER { k == 2 }"]);
	bulk(&t);

	let error = delete.commit().expect_err("the delete conflicts");
	assert_eq!(error.0.code, "TXN_001");
	let mut retry = open(&t, &["DELETE test::s FILTER { k == 1 }", "DELETE test::s FILTER { k == 2 }"]);
	retry.commit().expect("the retry commits");

	let after = metadata(&t);
	assert_eq!(after.row_count, 4);
}

#[test]
fn an_insert_after_a_delete_in_one_transaction_keeps_its_row_number() {
	// Losing the insert's reserved number would hand it out again and overwrite the row.
	let t = engine();
	let mut txn = open(&t, &["DELETE test::s FILTER { k == 2 }", "INSERT test::s [{ k: 8, v: 80 }]"]);

	txn.commit().expect("the transaction commits");

	let after = metadata(&t);
	assert_eq!(after.row_count, 3);
	t.command("INSERT test::s [{ k: 9, v: 90 }]");
	assert_eq!(row_numbers(&t).len(), 4, "two rows share a row number");
}

#[test]
fn a_delete_after_an_insert_in_one_transaction_keeps_the_insert_row_number() {
	// The delete changes metadata the insert already changed; applying only one of them would lose the other.
	let t = engine();
	let mut txn = open(&t, &["INSERT test::s [{ k: 8, v: 80 }]", "DELETE test::s FILTER { k == 2 }"]);

	txn.commit().expect("the transaction commits");

	let after = metadata(&t);
	assert_eq!(after.row_count, 3);
	t.command("INSERT test::s [{ k: 9, v: 90 }]");
	assert_eq!(row_numbers(&t).len(), 4, "two rows share a row number");
}

#[test]
fn a_delete_racing_an_insert_conflicts() {
	// A delete that commits over the insert would store a count that misses the new row.
	let t = engine();
	let mut delete = open(&t, &["DELETE test::s FILTER { k == 2 }"]);
	t.command("INSERT test::s [{ k: 4, v: 40 }]");

	let error = delete.commit().expect_err("the delete conflicts");

	assert_eq!(error.0.code, "TXN_001");
	let after = metadata(&t);
	assert_eq!(after.row_count, 4);
}

#[test]
fn an_admin_delete_racing_a_bulk_conflicts_and_keeps_the_bulk_rows_in_the_metadata() {
	// An admin commit has its own path; without the conflict it would store a count that misses the bulk rows.
	let t = engine();
	let mut delete = t.inner().begin_admin(TestEngine::identity()).expect("begin admin");
	if let Some(error) = delete.rql("DELETE test::s FILTER { k == 2 }", params::Params::None).error {
		panic!("the delete failed inside its transaction: {error:?}");
	}
	bulk(&t);

	let error = delete.commit().expect_err("the delete conflicts");
	assert_eq!(error.0.code, "TXN_001");

	let after = metadata(&t);
	assert_eq!(after.row_count, 6);
}
