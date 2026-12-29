// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::{
	Value,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

use super::*;
use crate::{
	result_set::rows::Rows,
	row::{layout::RowLayout, view::Row},
};

fn result_set_of(columns: Vec<(&str, ValueType, Vec<Value>)>) -> ResultSet {
	let len = columns.first().map_or(0, |(_, _, values)| values.len());
	let layout = RowLayout::overlay(columns.iter().map(|(name, value_type, _)| {
		(
			name.to_string(),
			FieldType {
				value_type: value_type.clone(),
				optional: false,
				bytes_max: None,
				dictionary_id: None,
				sumtype: None,
				none_only: false,
			},
		)
	}))
	.unwrap();
	let rows = (0..len)
		.map(|row| {
			Row::new(SmallVec::new(), columns.iter().map(|(_, _, values)| values[row].clone()).collect())
		})
		.collect();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

fn make_test_result_set() -> ResultSet {
	result_set_of(vec![
		("id", ValueType::Int64, vec![Value::Int64(1), Value::Int64(2), Value::Int64(3)]),
		(
			"name",
			ValueType::Utf8,
			vec![
				Value::Utf8("Alice".to_string()),
				Value::Utf8("Bob".to_string()),
				Value::Utf8(String::new()),
			],
		),
		("score", ValueType::Int32, vec![Value::Int32(100), Value::Int32(85), Value::Int32(92)]),
		(
			SystemColumn::RowNumbers.name(),
			SystemColumn::RowNumbers.ty(),
			vec![Value::Uint64(1), Value::Uint64(2), Value::Uint64(3)],
		),
	])
}

#[test]
fn test_column_by_name() {
	let result_set = make_test_result_set();
	assert!(result_set.column("id").is_some());
	assert!(result_set.column("name").is_some());
	assert!(result_set.column("nonexistent").is_none());
}

#[test]
fn test_row_count() {
	let result_set = make_test_result_set();
	assert_eq!(result_set.row_count(), 3);

	let empty = result_set_of(vec![]);
	assert_eq!(empty.row_count(), 0);
}

#[test]
fn test_get_value() {
	let result_set = make_test_result_set();

	let id: Option<i64> = result_set.get("id", 0).unwrap();
	assert_eq!(id, Some(1i64));

	let name: Option<String> = result_set.get("name", 0).unwrap();
	assert_eq!(name, Some("Alice".to_string()));

	let name_at_2: Option<String> = result_set.get("name", 2).unwrap();
	assert_eq!(name_at_2, Some(String::new()));
}

#[test]
fn test_errors() {
	let result_set = make_test_result_set();

	let err = result_set.get::<i64>("nonexistent", 0).unwrap_err();
	assert!(matches!(err, ResultSetError::ColumnNotFound { .. }));

	let err = result_set.get::<i64>("id", 100).unwrap_err();
	assert!(matches!(err, ResultSetError::RowOutOfBounds { .. }));

	let err = result_set.get::<i32>("id", 0).unwrap_err();
	assert!(matches!(err, ResultSetError::ValueError { .. }));
}
