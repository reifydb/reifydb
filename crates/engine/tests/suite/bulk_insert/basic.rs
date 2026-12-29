// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::params;

#[test]
fn test_table_insert_named_params() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::users { id: int32, name: utf8 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::users").row(params! { id: 1, name: "Alice" }).row(params! { id: 2, name: "Bob" }).done();

	let result = builder.execute().unwrap();

	assert_eq!(result.tables.len(), 1);
	assert_eq!(result.tables[0].namespace, "test");
	assert_eq!(result.tables[0].table, "users");
	assert_eq!(result.tables[0].inserted, 2);

	let result_sets = t.query("FROM test::users");
	assert_eq!(TestEngine::row_count(&result_sets), 2);

	let mut values: Vec<_> = result_sets[0]
		.rows()
		.map(|r| (r.get::<i32>("id").unwrap().unwrap(), r.get::<String>("name").unwrap().unwrap()))
		.collect();
	values.sort_by_key(|(id, _)| *id);
	assert_eq!(values, vec![(1, "Alice".to_string()), (2, "Bob".to_string())]);
}

#[test]
fn test_table_insert_ordinal_params() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::items { id: int32, value: float64 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::items").row(params![1, 10.5]).row(params![2, 20.5]).row(params![3, 30.5]).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].inserted, 3);

	let result_sets = t.query("FROM test::items");
	assert_eq!(TestEngine::row_count(&result_sets), 3);

	let mut values: Vec<_> = result_sets[0]
		.rows()
		.map(|r| (r.get::<i32>("id").unwrap().unwrap(), r.get::<f64>("value").unwrap().unwrap()))
		.collect();

	values.sort_by_key(|(id, _)| *id);
	assert_eq!(values.len(), 3);
	assert_eq!(values[0], (1, 10.5));
	assert_eq!(values[1], (2, 20.5));
	assert_eq!(values[2], (3, 30.5));
}

#[test]
fn test_table_insert_multiple_rows_chained() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::data { x: int32 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::data")
		.row(params! { x: 1 })
		.row(params! { x: 2 })
		.row(params! { x: 3 })
		.row(params! { x: 4 })
		.row(params! { x: 5 })
		.done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].inserted, 5);
}

#[test]
fn test_table_insert_rows_iterator() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::batch { n: int32 }");

	let rows: Vec<_> = (1..=10).map(|n| params! { n: n }).collect();

	let mut builder = t.bulk_insert(identity);
	builder.table("test::batch").rows(rows).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].inserted, 10);
}

#[test]
fn test_ringbuffer_insert_basic() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::events { id: int32, msg: utf8 } WITH { capacity: 100 }");

	let mut builder = t.bulk_insert(identity);
	builder.ringbuffer("test::events")
		.row(params! { id: 1, msg: "event1" })
		.row(params! { id: 2, msg: "event2" })
		.done();
	let result = builder.execute().unwrap();

	assert_eq!(result.ringbuffers.len(), 1);
	assert_eq!(result.ringbuffers[0].namespace, "test");
	assert_eq!(result.ringbuffers[0].ringbuffer, "events");
	assert_eq!(result.ringbuffers[0].inserted, 2);

	let result_sets = t.query("FROM test::events");
	assert_eq!(TestEngine::row_count(&result_sets), 2);

	let mut values: Vec<_> = result_sets[0]
		.rows()
		.map(|r| (r.get::<i32>("id").unwrap().unwrap(), r.get::<String>("msg").unwrap().unwrap()))
		.collect();
	values.sort_by_key(|(id, _)| *id);
	assert_eq!(values, vec![(1, "event1".to_string()), (2, "event2".to_string())]);
}

#[test]
fn test_mixed_table_and_ringbuffer() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::logs { id: int32 }");
	t.admin("CREATE RINGBUFFER test::stream { seq: int32 } WITH { capacity: 50 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::logs").row(params! { id: 1 }).row(params! { id: 2 }).done();
	builder.ringbuffer("test::stream")
		.row(params! { seq: 100 })
		.row(params! { seq: 101 })
		.row(params! { seq: 102 })
		.done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables.len(), 1);
	assert_eq!(result.tables[0].inserted, 2);
	assert_eq!(result.ringbuffers.len(), 1);
	assert_eq!(result.ringbuffers[0].inserted, 3);

	let table_result_sets = t.query("FROM test::logs");
	let mut table_ids: Vec<_> = table_result_sets[0].rows().map(|r| r.get::<i32>("id").unwrap().unwrap()).collect();
	table_ids.sort();
	assert_eq!(table_ids, vec![1, 2]);

	let rb_result_sets = t.query("FROM test::stream");
	let mut rb_seqs: Vec<_> = rb_result_sets[0].rows().map(|r| r.get::<i32>("seq").unwrap().unwrap()).collect();
	rb_seqs.sort();
	assert_eq!(rb_seqs, vec![100, 101, 102]);
}

#[test]
fn test_multiple_tables() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::table_a { a: int32 }");
	t.admin("CREATE TABLE test::table_b { b: int32 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::table_a").row(params! { a: 1 }).done();
	builder.table("test::table_b").row(params! { b: 2 }).row(params! { b: 3 }).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables.len(), 2);
	assert_eq!(result.tables[0].table, "table_a");
	assert_eq!(result.tables[0].inserted, 1);
	assert_eq!(result.tables[1].table, "table_b");
	assert_eq!(result.tables[1].inserted, 2);

	let result_sets_a = t.query("FROM test::table_a");
	let values_a: Vec<_> = result_sets_a[0].rows().map(|r| r.get::<i32>("a").unwrap().unwrap()).collect();
	assert_eq!(values_a, vec![1]);

	let result_sets_b = t.query("FROM test::table_b");
	let mut values_b: Vec<_> = result_sets_b[0].rows().map(|r| r.get::<i32>("b").unwrap().unwrap()).collect();
	values_b.sort();
	assert_eq!(values_b, vec![2, 3]);
}

#[test]
fn test_qualified_name_with_namespace() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE myns");
	t.admin("CREATE TABLE myns::mytable { val: int32 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("myns::mytable").row(params! { val: 42 }).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].namespace, "myns");
	assert_eq!(result.tables[0].table, "mytable");
	assert_eq!(result.tables[0].inserted, 1);
}

#[test]
fn test_qualified_name_default_namespace() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE TABLE default::simple { x: int32 }");

	let mut builder = t.bulk_insert(identity);
	// An unqualified name must resolve to the default namespace, not fault.
	builder.table("simple").row(params! { x: 1 }).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].namespace, "default");
	assert_eq!(result.tables[0].table, "simple");
	assert_eq!(result.tables[0].inserted, 1);
}

#[test]
fn test_empty_insert() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::empty { id: int32 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::empty").done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables.len(), 1);
	assert_eq!(result.tables[0].inserted, 0);

	let result_sets = t.query("FROM test::empty");
	assert_eq!(TestEngine::row_count(&result_sets), 0);
}

#[test]
fn test_single_row_insert() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::single { id: int32, data: utf8 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::single").row(params! { id: 1, data: "only one" }).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].inserted, 1);

	let result_sets = t.query("FROM test::single");
	let rows: Vec<_> = result_sets[0].rows().collect();
	assert_eq!(rows[0].get::<i32>("id").unwrap(), Some(1));
	assert_eq!(rows[0].get::<String>("data").unwrap(), Some("only one".to_string()));
}

#[test]
fn test_result_structure() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE ns1");
	t.admin("CREATE NAMESPACE ns2");
	t.admin("CREATE TABLE ns1::t1 { a: int32 }");
	t.admin("CREATE TABLE ns2::t2 { b: int32 }");
	t.admin("CREATE RINGBUFFER ns1::rb1 { c: int32 } WITH { capacity: 10 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("ns1::t1").row(params! { a: 1 }).row(params! { a: 2 }).done();
	builder.table("ns2::t2").row(params! { b: 3 }).done();
	builder.ringbuffer("ns1::rb1").row(params! { c: 4 }).row(params! { c: 5 }).row(params! { c: 6 }).done();
	let result = builder.execute().unwrap();

	// Results stay in declaration order and keep tables and ringbuffers in separate lists.
	assert_eq!(result.tables.len(), 2);

	assert_eq!(result.tables[0].namespace, "ns1");
	assert_eq!(result.tables[0].table, "t1");
	assert_eq!(result.tables[0].inserted, 2);

	assert_eq!(result.tables[1].namespace, "ns2");
	assert_eq!(result.tables[1].table, "t2");
	assert_eq!(result.tables[1].inserted, 1);

	assert_eq!(result.ringbuffers.len(), 1);
	assert_eq!(result.ringbuffers[0].namespace, "ns1");
	assert_eq!(result.ringbuffers[0].ringbuffer, "rb1");
	assert_eq!(result.ringbuffers[0].inserted, 3);
}

#[test]
fn one_row_inserts_into_the_same_table_run_as_one_insert_per_table() {
	// Without merging, every done() call repeats the whole per-insert setup and reports its own result.
	let t = TestEngine::new();
	let identity = TestEngine::identity();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::table_a { a: int32 }");
	t.admin("CREATE TABLE test::table_b { b: int32 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::table_a").row(params! { a: 1 }).done();
	builder.table("test::table_b").row(params! { b: 10 }).done();
	builder.table("test::table_a").row(params! { a: 2 }).done();
	builder.table("test::table_b").row(params! { b: 11 }).done();
	builder.table("test::table_a").row(params! { a: 3 }).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables.len(), 2);
	assert_eq!((result.tables[0].table.as_str(), result.tables[0].inserted), ("table_a", 3));
	assert_eq!((result.tables[1].table.as_str(), result.tables[1].inserted), ("table_b", 2));

	let result_sets_a = t.query("FROM test::table_a");
	let mut values_a: Vec<_> = result_sets_a[0].rows().map(|r| r.get::<i32>("a").unwrap().unwrap()).collect();
	values_a.sort();
	assert_eq!(values_a, vec![1, 2, 3]);
	let result_sets_b = t.query("FROM test::table_b");
	let mut values_b: Vec<_> = result_sets_b[0].rows().map(|r| r.get::<i32>("b").unwrap().unwrap()).collect();
	values_b.sort();
	assert_eq!(values_b, vec![10, 11]);
}

#[test]
fn merged_one_row_inserts_number_their_rows_in_the_order_they_were_added() {
	// Without appending in call order, a merged insert would hand out row numbers out of arrival order.
	let t = TestEngine::new();
	let identity = TestEngine::identity();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::ordered { v: int32 }");
	t.admin("CREATE TABLE test::other { v: int32 }");

	let mut builder = t.bulk_insert(identity);
	for v in [30, 10, 20] {
		builder.table("test::ordered").row(params! { v: v }).done();
		builder.table("test::other").row(params! { v: v }).done();
	}
	builder.execute().unwrap();

	let result_sets = t.query("FROM test::ordered");
	let values: Vec<i32> = result_sets[0].rows().map(|r| r.get::<i32>("v").unwrap().unwrap()).collect();
	assert_eq!(values, vec![20, 10, 30], "a table scan returns the newest row number first");
}

#[test]
fn test_large_batch() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::large { n: int32 }");

	let rows: Vec<_> = (1..=1000).map(|n| params! { n: n }).collect();

	let mut builder = t.bulk_insert(identity);
	builder.table("test::large").rows(rows).done();
	let result = builder.execute().unwrap();

	assert_eq!(result.tables[0].inserted, 1000);

	let result_sets = t.query("FROM test::large");
	assert_eq!(TestEngine::row_count(&result_sets), 1000);
}
