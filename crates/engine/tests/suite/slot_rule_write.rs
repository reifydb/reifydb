// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_engine::bulk_insert::builder::{BulkInsertBuilder, ValidationMode};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{
	error::Diagnostic,
	params::Params,
	value::{Value, value_type::ValueType},
};

fn engine(column_type: &str) -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");
	t.admin(&format!("CREATE TABLE s::t {{ k: int64, d: {column_type} }}"));
	t.admin(&format!("CREATE RINGBUFFER s::r {{ k: int64, d: {column_type} }} WITH {{ capacity: 10 }}"));
	t.admin(&format!("CREATE SERIES s::x {{ k: int64, d: {column_type} }} WITH {{ key: k }}"));
	t
}

fn returned(t: &TestEngine, rql: &str) -> Vec<Value> {
	let result = t.inner().command_as(TestEngine::identity(), rql, Params::None);
	if let Some(e) = result.error {
		panic!("command failed: {e:?}");
	}
	let frame = result.frames.last().unwrap();
	let column = frame.layout.position("d").expect("column d");
	frame.rows.iter().map(|row| frame.layout.values(row)[column].clone()).collect()
}

fn execute<V: ValidationMode>(
	mut builder: BulkInsertBuilder<'_, V>,
	target: &str,
	d: Value,
) -> Result<(), Box<Diagnostic>> {
	let rows = vec![Params::from(HashMap::from([("k".to_string(), Value::Int64(1)), ("d".to_string(), d)]))];
	match target {
		"s::r" => {
			builder.ringbuffer(target).rows(rows).done();
		}
		"s::x" => {
			builder.series(target).rows(rows).done();
		}
		_ => {
			builder.table(target).rows(rows).done();
		}
	}
	builder.execute().map(|_| ()).map_err(|e| e.0)
}

#[test]
fn inserting_a_none_of_blob_into_an_optional_date_column_is_an_unsupported_cast() {
	// A none of blob must be refused like a blob value, never stored as a date none.
	let t = engine("Option(date)");
	for target in ["s::t", "s::r", "s::x"] {
		let err = t.command_err(&format!("INSERT {target} [{{ k: 1, d: cast(none, blob) }}]"));
		assert!(err.contains("CAST_001"), "{target}: {err}");
		assert_eq!(TestEngine::row_count(&t.query(&format!("FROM {target}"))), 0, "{target}");
	}
}

#[test]
fn updating_to_a_none_of_blob_in_an_optional_date_column_is_an_unsupported_cast() {
	// UPDATE goes through the same coercion, so the refusal must not depend on the statement kind.
	let t = engine("Option(date)");
	t.command("INSERT s::t [{ k: 1, d: none }]");
	let err = t.command_err("UPDATE s::t { d: cast(none, blob) } FILTER { k == 1 }");
	assert!(err.contains("CAST_001"), "{err}");
}

#[test]
fn a_none_of_a_castable_type_is_returned_as_a_none_of_the_column_type() {
	// RETURNING shows the written value, so a none of utf8 left uncast would leak its own type.
	let t = engine("Option(int32)");
	for target in ["s::t", "s::r", "s::x"] {
		let rql = format!("INSERT {target} [{{ k: 1, d: cast(none, utf8) }}] RETURNING {{ d }}");
		assert_eq!(returned(&t, &rql), vec![Value::none_of(ValueType::Int32)], "{target}");
	}
}

#[test]
fn a_plain_none_is_returned_as_a_none_of_the_column_type() {
	// A plain none must adopt the column type on write, not only when read back from storage.
	let t = engine("Option(int32)");
	assert_eq!(
		returned(&t, "INSERT s::t [{ k: 1, d: none }] RETURNING { d }"),
		vec![Value::none_of(ValueType::Int32)]
	);
}

#[test]
fn bulk_inserting_a_none_of_blob_into_an_optional_date_column_is_an_unsupported_cast() {
	// Bulk insert must apply the same slot rule as RQL INSERT, checked and unchecked.
	let t = engine("Option(date)");
	for target in ["s::t", "s::r", "s::x"] {
		for checked in [true, false] {
			let d = Value::none_of(ValueType::Blob);
			let err = match checked {
				true => execute(t.bulk_insert(TestEngine::identity()), target, d),
				false => execute(t.bulk_insert_unchecked(TestEngine::identity()), target, d),
			}
			.expect_err(&format!("{target} checked={checked}"));
			assert_eq!(err.code, "CAST_001", "{target} checked={checked}: {err:?}");
			assert_eq!(err.fragment.text(), "d", "{target}: the error must name the column");
			assert_eq!(TestEngine::row_count(&t.query(&format!("FROM {target}"))), 0, "{target}");
		}
	}
}

#[test]
fn bulk_inserting_a_none_of_a_castable_type_is_accepted() {
	// Only uncastable none types are refused, so a none of utf8 into Option(int32) must still be stored.
	let t = engine("Option(int32)");
	for target in ["s::t", "s::r", "s::x"] {
		execute(t.bulk_insert(TestEngine::identity()), target, Value::none_of(ValueType::Utf8))
			.unwrap_or_else(|e| panic!("{target}: {e:?}"));
		assert_eq!(TestEngine::row_count(&t.query(&format!("FROM {target}"))), 1, "{target}");
	}
}
