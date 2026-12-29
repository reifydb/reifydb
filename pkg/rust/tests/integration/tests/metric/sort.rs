// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::Value;
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*};

fn sized(sizes: &[u64]) -> TestDb {
	let db = TestDb::memory();
	db.admin("CREATE NAMESPACE test");
	db.admin("CREATE TABLE test::objects { id: int32, size: uint64 }");
	for (id, size) in sizes.iter().enumerate() {
		db.command(&format!("INSERT test::objects [{{ id: {id}, size: {size} }}]"));
	}
	db
}

fn sizes(db: &TestDb, rql: &str) -> Vec<u64> {
	let result_sets = db.query(rql);
	column_values(result_sets.first().expect("the sort must answer one result set"), "size")
		.into_iter()
		.map(|value| match value {
			Value::Uint64(size) => size,
			other => panic!("the size column must be an unsigned number, found {other:?}"),
		})
		.collect()
}

#[test]
fn a_multiline_sort_orders_every_row() {
	// Insert order differs from both sort orders, otherwise a sort that does nothing would pass.
	let db = sized(&[30, 10, 20]);

	assert_eq!(sizes(&db, "from test::objects\nfilter {size > 0}\nsort {size:asc}"), vec![10, 20, 30]);
}

#[test]
fn asc_is_not_desc() {
	let db = sized(&[30, 10, 20]);

	let asc = sizes(&db, "from test::objects\nfilter {size > 0}\nsort {size:asc}");
	let desc = sizes(&db, "from test::objects\nfilter {size > 0}\nsort {size:desc}");

	assert_eq!(asc.first(), Some(&10), "an ascending sort must never start with the largest row");
	assert_eq!(desc.first(), Some(&30), "a descending sort must never start with the smallest row");
}

#[test]
fn a_desc_sort_is_the_exact_reverse_of_an_asc_sort() {
	// 9 and 100 sort the other way round as text, so a text comparison must fail here.
	let db = sized(&[100, 9, 2_000, 30]);

	let asc = sizes(&db, "FROM test::objects FILTER {size > 0} SORT {size:ASC}");
	let desc = sizes(&db, "FROM test::objects FILTER {size > 0} SORT {size:DESC}");

	assert_eq!(asc, vec![9, 30, 100, 2_000]);
	assert_eq!(desc, vec![2_000, 100, 30, 9]);
}
