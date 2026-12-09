// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array, LargeStringArray, RecordBatch, UInt64Array};
use arrow_schema::{FieldRef, Schema};

use reifydb_value::value::{
	column_view::ColumnView,
	system_columns::{SystemColumn, with_system_column},
	value_type::{
		ValueType,
		field::{FieldType, from_field, to_field},
	},
};
use smallvec::SmallVec;

use super::*;
use crate::row::{layout::RowLayout, view::Row};

fn frame_of(batch: RecordBatch) -> Frame {
	let schema = batch.schema_ref();
	let mut columns = Vec::new();
	let mut views = Vec::new();
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		columns.push((field.name().clone(), from_field(field).unwrap()));
		views.push(ColumnView::try_from((array, field.as_ref())).unwrap());
	}
	let rows = (0..batch.num_rows())
		.map(|row| Row::new(SmallVec::new(), views.iter().map(|view| view.get_value(row)).collect()))
		.collect();
	Frame {
		layout: Arc::new(RowLayout::overlay(columns).unwrap()),
		rows,
		op: None,
	}
}

fn column(name: &str, value_type: ValueType, array: ArrayRef) -> (FieldRef, ArrayRef) {
	let field_type = FieldType {
		value_type: Some(value_type),
		..FieldType::default()
	};
	(Arc::new(to_field(name, &field_type)), array)
}

fn make_test_frame() -> Frame {
	let (fields, arrays): (Vec<FieldRef>, Vec<ArrayRef>) = vec![
		column("id", ValueType::Int64, Arc::new(Int64Array::from(vec![1i64, 2, 3]))),
		column(
			"name",
			ValueType::Utf8,
			Arc::new(LargeStringArray::from(vec!["Alice".to_string(), "Bob".to_string(), String::new()])),
		),
		column("score", ValueType::Int32, Arc::new(Int32Array::from(vec![100i32, 85, 92]))),
	]
	.into_iter()
	.unzip();
	let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
	let batch = with_system_column(batch, SystemColumn::RowNumbers, Arc::new(UInt64Array::from(vec![1u64, 2, 3])))
		.unwrap();
	frame_of(batch)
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

	let empty = frame_of(RecordBatch::new_empty(Arc::new(Schema::empty())));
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
