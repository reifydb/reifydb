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
use crate::row::{layout::RowLayout, view::Row};

fn frame_of(columns: Vec<(&str, ValueType, Vec<Value>)>) -> Frame {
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
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}

fn make_test_frame() -> Frame {
	frame_of(vec![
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
	let frame = make_test_frame();
	assert!(frame.column("id").is_some());
	assert!(frame.column("name").is_some());
	assert!(frame.column("nonexistent").is_none());
}

#[test]
fn test_row_count() {
	let frame = make_test_frame();
	assert_eq!(frame.row_count(), 3);

	let empty = frame_of(vec![]);
	assert_eq!(empty.row_count(), 0);
}

#[test]
fn test_get_value() {
	let frame = make_test_frame();

	let id: Option<i64> = frame.get("id", 0).unwrap();
	assert_eq!(id, Some(1i64));

	let name: Option<String> = frame.get("name", 0).unwrap();
	assert_eq!(name, Some("Alice".to_string()));

	let name_at_2: Option<String> = frame.get("name", 2).unwrap();
	assert_eq!(name_at_2, Some(String::new()));
}

#[test]
fn test_errors() {
	let frame = make_test_frame();

	let err = frame.get::<i64>("nonexistent", 0).unwrap_err();
	assert!(matches!(err, FrameError::ColumnNotFound { .. }));

	let err = frame.get::<i64>("id", 100).unwrap_err();
	assert!(matches!(err, FrameError::RowOutOfBounds { .. }));

	let err = frame.get::<i32>("id", 0).unwrap_err();
	assert!(matches!(err, FrameError::ValueError { .. }));
}
