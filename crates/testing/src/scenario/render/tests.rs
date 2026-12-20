// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::scenario::render::{insert_statements, literal, row};

#[test]
fn utf8_literal_is_quoted() {
	assert_eq!(literal(&Value::Utf8("user_1".to_string())), "\"user_1\"");
}

#[test]
fn utf8_literal_escapes_embedded_quotes_and_backslashes() {
	assert_eq!(literal(&Value::Utf8("a\"b".to_string())), "\"a\\\"b\"");
	assert_eq!(literal(&Value::Utf8("a\\b".to_string())), "\"a\\\\b\"");
}

#[test]
fn missing_value_renders_as_none() {
	assert_eq!(
		literal(&Value::None {
			inner: ValueType::Int64,
		}),
		"none"
	);
}

#[test]
fn numeric_and_boolean_literals_are_bare() {
	assert_eq!(literal(&Value::Int64(42)), "42");
	assert_eq!(literal(&Value::Int64(-7)), "-7");
	assert_eq!(literal(&Value::Bool(true)), "true");
}

#[test]
fn row_renders_column_value_pairs() {
	let rendered = row(&["id", "name"], &[Value::Int64(1), Value::Utf8("a".to_string())]);
	assert_eq!(rendered, "{ id: 1, name: \"a\" }");
}

#[test]
#[should_panic(expected = "row generator produced")]
fn row_rejects_arity_mismatch() {
	row(&["id", "name"], &[Value::Int64(1)]);
}

#[test]
fn insert_statements_split_on_batch_size() {
	let rows = (0..5u64).map(|i| vec![Value::Int64(i as i64)]);
	let statements = insert_statements("bench::t", &["id"], rows, 2);

	assert_eq!(statements.len(), 3);
	assert_eq!(statements[0], "INSERT bench::t [{ id: 0 }, { id: 1 }]");
	assert_eq!(statements[2], "INSERT bench::t [{ id: 4 }]");
}

#[test]
fn insert_statements_emit_nothing_for_an_empty_dataset() {
	let statements = insert_statements("bench::t", &["id"], Vec::new().into_iter(), 100);
	assert!(statements.is_empty());
}
