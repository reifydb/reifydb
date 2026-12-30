// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::params;

#[test]
fn test_error_namespace_not_found() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	let mut builder = t.bulk_insert(identity);
	builder.table("nonexistent::mytable").row(params! { id: 1 }).done();
	let result = builder.execute();

	assert!(result.is_err());
	let err = result.unwrap_err();
	let msg = format!("{}", err);
	assert!(msg.contains("namespace") || msg.contains("not found"), "Expected namespace error, got: {}", msg);
}

#[test]
fn test_error_table_not_found() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::nonexistent").row(params! { id: 1 }).done();
	let result = builder.execute();

	assert!(result.is_err());
	let err = result.unwrap_err();
	let msg = format!("{}", err);
	assert!(msg.contains("table") || msg.contains("not found"), "Expected table error, got: {}", msg);
}

#[test]
fn test_error_ringbuffer_not_found() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");

	let mut builder = t.bulk_insert(identity);
	builder.ringbuffer("test::nonexistent").row(params! { id: 1 }).done();
	let result = builder.execute();

	assert!(result.is_err());
	let err = result.unwrap_err();
	let msg = format!("{}", err);
	assert!(
		msg.contains("ring") || msg.contains("buffer") || msg.contains("not found"),
		"Expected ringbuffer error, got: {}",
		msg
	);
}

#[test]
fn test_error_column_not_found() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::users { id: int32, name: utf8 }");

	// An unknown column must fault; silently dropping it would lose the caller's data.
	let mut builder = t.bulk_insert(identity);
	builder.table("test::users").row(params! { id: 1, name: "Alice", unknown_column: "value" }).done();
	let result = builder.execute();

	assert!(result.is_err());
	let err = result.unwrap_err();
	let msg = format!("{}", err);
	assert!(msg.contains("column") || msg.contains("not found"), "Expected column error, got: {}", msg);
}

#[test]
fn test_error_too_many_values() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::small { a: int32, b: int32 }");

	// Five ordinal values against two columns must fault rather than be truncated.
	let mut builder = t.bulk_insert(identity);
	builder.table("test::small").row(params![1, 2, 3, 4, 5]).done();
	let result = builder.execute();

	assert!(result.is_err());
	let err = result.unwrap_err();
	let msg = format!("{}", err);
	assert!(
		msg.contains("too many") || msg.contains("values") || msg.contains("column"),
		"Expected too many values error, got: {}",
		msg
	);
}

#[test]
fn test_error_coercion_failure() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::typed { num: int32 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::typed").row(params! { num: "not_a_number" }).done();
	let result = builder.execute();

	assert!(result.is_err());
	let err = result.unwrap_err();
	let msg = format!("{}", err);
	assert!(
		msg.contains("type") || msg.contains("coerce") || msg.contains("convert") || msg.contains("cast"),
		"Expected coercion error, got: {}",
		msg
	);
}

#[test]
fn test_error_ringbuffer_namespace_not_found() {
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	let mut builder = t.bulk_insert(identity);
	builder.ringbuffer("nonexistent::events").row(params! { id: 1 }).done();
	let result = builder.execute();

	assert!(result.is_err());
	let err = result.unwrap_err();
	let msg = format!("{}", err);
	assert!(msg.contains("namespace") || msg.contains("not found"), "Expected namespace error, got: {}", msg);
}

#[test]
fn a_bulk_insert_of_none_into_a_required_column_names_the_table_and_column() {
	// A refused none must say which table and column it hit, otherwise a caller with many tables cannot find it.
	let t = TestEngine::new();
	let identity = TestEngine::identity();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::people { id: int32, name: utf8 }");

	let mut builder = t.bulk_insert(identity);
	builder.table("test::people").row(params! { id: 1i32 }).done();
	let err = builder.execute().err().expect("a none in a required column must be refused");

	assert_eq!(err.0.code, "CONSTRAINT_007", "{err:?}");
	assert!(err.0.message.contains("test::people.name"), "{}", err.0.message);
	assert_eq!(err.0.fragment.text(), "name", "{err:?}");
	assert_eq!(TestEngine::row_count(&t.query("FROM test::people")), 0);
}
