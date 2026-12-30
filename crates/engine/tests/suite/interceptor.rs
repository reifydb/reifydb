// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_model::row::row_shape_from_columns;
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::interceptor::{
	dictionary_row::dictionary_row_pre_insert,
	interceptors::Interceptors,
	ringbuffer_row::{ringbuffer_row_pre_insert, ringbuffer_row_pre_update},
	series_row::{series_row_pre_insert, series_row_pre_update},
	table_row::{table_row_pre_insert, table_row_pre_update},
};
use reifydb_value::value::{Value, value_type::ValueType};

const MUTATED_VALUE: i64 = 999;

#[test]
fn test_table_row_pre_insert_mutates_row() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.table_row_pre_insert.add(Arc::new(table_row_pre_insert(|ctx| {
			let shape = row_shape_from_columns(RowFamily::Table, &ctx.table.columns);
			shape.set_value(&mut ctx.rows[0], 1, &Value::Int64(MUTATED_VALUE))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { a: int64, b: int64 }");
	t.command("INSERT test::t [{ a: 1, b: 2 }]");

	let result_sets = t.query("FROM test::t");
	let row = result_sets[0].rows().next().unwrap();
	assert_eq!(row.get::<i64>("b").unwrap().unwrap(), MUTATED_VALUE);
}

#[test]
fn test_table_row_pre_update_mutates_row() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.table_row_pre_update.add(Arc::new(table_row_pre_update(|ctx| {
			let shape = row_shape_from_columns(RowFamily::Table, &ctx.table.columns);
			shape.set_value(&mut ctx.rows[0], 1, &Value::Int64(MUTATED_VALUE))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { a: int64, b: int64 }");
	t.command("INSERT test::t [{ a: 1, b: 2 }]");
	t.command("UPDATE test::t { b: 3 } FILTER { a == 1 }");

	let result_sets = t.query("FROM test::t");
	let row = result_sets[0].rows().next().unwrap();
	assert_eq!(row.get::<i64>("b").unwrap().unwrap(), MUTATED_VALUE);
}

#[test]
fn test_ringbuffer_row_pre_insert_mutates_row() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.ringbuffer_row_pre_insert.add(Arc::new(ringbuffer_row_pre_insert(|ctx| {
			let shape = row_shape_from_columns(RowFamily::RingBuffer, &ctx.ringbuffer.columns);
			shape.set_value(&mut ctx.rows[0], 1, &Value::Int64(MUTATED_VALUE))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::rb { a: int64, b: int64 } WITH { capacity: 10 }");
	t.command("INSERT test::rb [{ a: 1, b: 2 }]");

	let result_sets = t.query("FROM test::rb");
	let row = result_sets[0].rows().next().unwrap();
	assert_eq!(row.get::<i64>("b").unwrap().unwrap(), MUTATED_VALUE);
}

#[test]
fn test_ringbuffer_row_pre_update_mutates_row() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.ringbuffer_row_pre_update.add(Arc::new(ringbuffer_row_pre_update(|ctx| {
			let shape = row_shape_from_columns(RowFamily::RingBuffer, &ctx.ringbuffer.columns);
			shape.set_value(&mut ctx.rows[0], 1, &Value::Int64(MUTATED_VALUE))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::rb { a: int64, b: int64 } WITH { capacity: 10 }");
	t.command("INSERT test::rb [{ a: 1, b: 2 }]");
	t.command("UPDATE test::rb { b: 3 } FILTER { a == 1 }");

	let result_sets = t.query("FROM test::rb");
	let row = result_sets[0].rows().next().unwrap();
	assert_eq!(row.get::<i64>("b").unwrap().unwrap(), MUTATED_VALUE);
}

#[test]
fn test_dictionary_row_pre_insert_mutates_value() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.dictionary_row_pre_insert.add(Arc::new(dictionary_row_pre_insert(|ctx| {
			ctx.values[0] = Value::Utf8("MUTATED".into());
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::d FOR Utf8 AS Uint64");
	t.command("INSERT test::d [{ value: 'hello' }]");

	let result_sets = t.query("FROM test::d");
	let row = result_sets[0].rows().next().unwrap();
	assert_eq!(row.get::<String>("value").unwrap().unwrap(), "MUTATED");
}

fn series_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![RowShapeField::of("ts", ValueType::Int64), RowShapeField::of("val", ValueType::Int64)],
	)
}

#[test]
fn test_series_row_pre_insert_mutates_row() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.series_row_pre_insert.add(Arc::new(series_row_pre_insert(|ctx| {
			let shape = series_shape();
			shape.set_value(&mut ctx.rows[0], 1, &Value::Int64(MUTATED_VALUE))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: int64, val: int64 } WITH { key: ts }");
	t.command("INSERT test::s [{ ts: 1000, val: 42 }]");

	let result_sets = t.query("FROM test::s");
	let row = result_sets[0].rows().next().unwrap();
	assert_eq!(row.get::<i64>("val").unwrap().unwrap(), MUTATED_VALUE);
}

#[test]
fn test_series_row_pre_update_mutates_row() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.series_row_pre_update.add(Arc::new(series_row_pre_update(|ctx| {
			let shape = series_shape();
			shape.set_value(&mut ctx.rows[0], 1, &Value::Int64(MUTATED_VALUE))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: int64, val: int64 } WITH { key: ts }");
	t.command("INSERT test::s [{ ts: 1000, val: 42 }]");
	t.command("UPDATE test::s { val: 100 } FILTER { ts == 1000 }");

	let result_sets = t.query("FROM test::s");
	let row = result_sets[0].rows().next().unwrap();
	assert_eq!(row.get::<i64>("val").unwrap().unwrap(), MUTATED_VALUE);
}

#[test]
fn test_table_row_pre_update_partition_change_rejected() {
	// A pre-update interceptor runs after the statement's own partition check and after the
	// storage key was computed, so flipping a partition column here would write the row under
	// a stale key unless the partition is re-validated afterwards.
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.table_row_pre_update.add(Arc::new(table_row_pre_update(|ctx| {
			let shape = row_shape_from_columns(RowFamily::Table, &ctx.table.columns);
			shape.set_value(&mut ctx.rows[0], 1, &Value::Utf8("eu".into()))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int64, region: utf8, n: int64 } WITH { partition: { by: { region } } }");
	t.command(r#"INSERT test::t [{ id: 1, region: "us", n: 1 }]"#);

	// The statement assigns only `n`, so the statement-level check cannot catch this.
	let err = t.command_err("UPDATE test::t { n: 2 } FILTER { id == 1 }");
	assert!(err.contains("PART_002"), "expected PART_002 (ImmutablePartitionColumn), got: {err}");
}

#[test]
fn test_ringbuffer_row_pre_update_partition_change_rejected() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.ringbuffer_row_pre_update.add(Arc::new(ringbuffer_row_pre_update(|ctx| {
			let shape = row_shape_from_columns(RowFamily::RingBuffer, &ctx.ringbuffer.columns);
			shape.set_value(&mut ctx.rows[0], 1, &Value::Utf8("eu".into()))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin(
		"CREATE RINGBUFFER test::rb { id: int64, region: utf8, n: int64 } WITH { capacity: 10, partition: { by: { region } } }",
	);
	t.command(r#"INSERT test::rb [{ id: 1, region: "us", n: 1 }]"#);

	let err = t.command_err("UPDATE test::rb { n: 2 } FILTER { id == 1 }");
	assert!(err.contains("PART_002"), "expected PART_002 (ImmutablePartitionColumn), got: {err}");
}

fn partitioned_series_shape() -> RowShape {
	// Series storage is [key, ...data], not the declared column order, so a lookup by index
	// within the declared columns would land on the key instead of the partition column.
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::of("ts", ValueType::Int64),
			RowShapeField::of("region", ValueType::Utf8),
			RowShapeField::of("n", ValueType::Int64),
		],
	)
}

#[test]
fn test_series_row_pre_update_partition_change_rejected() {
	let t = TestEngine::new();

	t.add_interceptor_factory(Arc::new(|interceptors: &mut Interceptors| {
		interceptors.series_row_pre_update.add(Arc::new(series_row_pre_update(|ctx| {
			let shape = partitioned_series_shape();
			shape.set_value(&mut ctx.rows[0], 1, &Value::Utf8("eu".into()))
				.expect("test row value must encode");
			Ok(())
		})));
	}));

	t.admin("CREATE NAMESPACE test");
	t.admin(
		"CREATE SERIES test::s { region: utf8, ts: int64, n: int64 } WITH { key: ts, partition: { by: { region } } }",
	);
	t.command(r#"INSERT test::s [{ region: "us", ts: 1000, n: 1 }]"#);

	let err = t.command_err("UPDATE test::s { n: 2 } FILTER { ts == 1000 }");
	assert!(err.contains("PART_002"), "expected PART_002 (ImmutablePartitionColumn), got: {err}");
}
