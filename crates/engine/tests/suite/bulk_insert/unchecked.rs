// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_value::params;

#[test]
fn test_unchecked_mode_basic_insert() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::unchecked_tbl { id: int32, name: utf8 }");

	let mut builder = t.bulk_insert_unchecked(identity);
	builder.table("test::unchecked_tbl")
		.row(params! { id: 1i32, name: "Alice" })
		.row(params! { id: 2i32, name: "Bob" })
		.done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].inserted, 2);

	let frames = t.query("FROM test::unchecked_tbl");
	assert_eq!(TestEngine::row_count(&frames), 2);

	let mut values: Vec<_> = frames[0]
		.rows()
		.map(|r| (r.get::<i32>("id").unwrap().unwrap(), r.get::<String>("name").unwrap().unwrap()))
		.collect();
	values.sort_by_key(|(id, _)| *id);
	assert_eq!(values, vec![(1, "Alice".to_string()), (2, "Bob".to_string())]);
}

#[test]
fn test_unchecked_mode_ringbuffer() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::unchecked_rb { seq: int32, data: utf8 } WITH { capacity: 100 }");

	let mut builder = t.bulk_insert_unchecked(identity);
	builder.ringbuffer("test::unchecked_rb")
		.row(params! { seq: 1i32, data: "first" })
		.row(params! { seq: 2i32, data: "second" })
		.done();
	let result = builder.execute().unwrap();

	assert_eq!(result.ringbuffers[0].inserted, 2);

	let frames = t.query("FROM test::unchecked_rb");
	assert_eq!(TestEngine::row_count(&frames), 2);

	let mut values: Vec<_> = frames[0]
		.rows()
		.map(|r| (r.get::<i32>("seq").unwrap().unwrap(), r.get::<String>("data").unwrap().unwrap()))
		.collect();
	values.sort_by_key(|(seq, _)| *seq);
	assert_eq!(values, vec![(1, "first".to_string()), (2, "second".to_string())]);
}

#[test]
fn test_unchecked_mode_mixed_batch() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t1 { a: int32 }");
	t.admin("CREATE TABLE test::t2 { b: int32 }");
	t.admin("CREATE RINGBUFFER test::rb1 { c: int32 } WITH { capacity: 50 }");

	let mut builder = t.bulk_insert_unchecked(identity);
	builder.table("test::t1").row(params! { a: 10i32 }).done();
	builder.table("test::t2").row(params! { b: 20i32 }).row(params! { b: 30i32 }).done();
	builder.ringbuffer("test::rb1").row(params! { c: 100i32 }).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables.len(), 2);
	assert_eq!(result.tables[0].inserted, 1);
	assert_eq!(result.tables[1].inserted, 2);
	assert_eq!(result.ringbuffers.len(), 1);
	assert_eq!(result.ringbuffers[0].inserted, 1);
}

#[test]
fn test_unchecked_mode_large_batch() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::large { n: int32 }");

	let rows: Vec<_> = (1..=1000).map(|n| params! { n: n }).collect();

	let mut builder = t.bulk_insert_unchecked(identity);
	builder.table("test::large").rows(rows).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].inserted, 1000);

	let frames = t.query("FROM test::large");
	assert_eq!(TestEngine::row_count(&frames), 1000);
}

#[test]
fn a_bulk_insert_of_none_into_a_required_column_names_the_table_and_column() {
	// A refused none must say which table and column it hit, otherwise a caller with many tables cannot find it.
	let t = TestEngine::new();
	let identity = TestEngine::identity();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::people { id: int32, name: utf8 }");

	let mut unchecked = t.bulk_insert_unchecked(identity);
	unchecked.table("test::people").row(params! { id: 1i32 }).done();
	let unchecked_err = unchecked.execute().err().expect("a none in a required column must be refused unchecked");

	let mut checked = t.bulk_insert(identity);
	checked.table("test::people").row(params! { id: 1i32 }).done();
	let checked_err = checked.execute().err().expect("a none in a required column must be refused checked");

	for err in [unchecked_err, checked_err] {
		assert_eq!(err.0.code, "CONSTRAINT_007", "{err:?}");
		assert!(err.0.message.contains("test::people.name"), "{}", err.0.message);
		assert_eq!(err.0.fragment.text(), "name", "{err:?}");
	}
	assert_eq!(TestEngine::row_count(&t.query("FROM test::people")), 0);
}
