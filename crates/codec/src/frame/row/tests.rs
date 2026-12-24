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
		(
			SystemColumn::RowNumbers.name(),
			SystemColumn::RowNumbers.ty(),
			vec![Value::Uint64(100), Value::Uint64(200), Value::Uint64(300)],
		),
	])
}

#[test]
fn test_rows_iterator() {
	let frame = make_test_frame();
	let rows: Vec<_> = frame.rows().collect();

	assert_eq!(rows.len(), 3);
	assert_eq!(rows[0].get::<i64>("id").unwrap(), Some(1i64));
	assert_eq!(rows[1].get::<i64>("id").unwrap(), Some(2i64));
	assert_eq!(rows[2].get::<i64>("id").unwrap(), Some(3i64));
}

#[test]
fn test_row_get() {
	let frame = make_test_frame();
	let mut rows = frame.rows();

	let row0 = rows.next().unwrap();
	assert_eq!(row0.get::<i64>("id").unwrap(), Some(1i64));
	assert_eq!(row0.get::<String>("name").unwrap(), Some("Alice".to_string()));

	let row2 = rows.nth(1).unwrap();
	assert_eq!(row2.get::<i64>("id").unwrap(), Some(3i64));
	assert_eq!(row2.get::<String>("name").unwrap(), Some(String::new()));
}

#[test]
fn test_exact_size_iterator() {
	let frame = make_test_frame();
	let rows = frame.rows();

	assert_eq!(rows.len(), 3);
}

#[test]
fn test_double_ended_iterator() {
	let frame = make_test_frame();
	let mut rows = frame.rows();

	let last = rows.next_back().unwrap();
	assert_eq!(last.get::<i64>("id").unwrap(), Some(3i64));

	let first = rows.next().unwrap();
	assert_eq!(first.get::<i64>("id").unwrap(), Some(1i64));
}
