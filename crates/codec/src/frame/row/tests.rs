// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, LargeStringArray, RecordBatch, UInt64Array};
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
	]
	.into_iter()
	.unzip();
	let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
	let batch = with_system_column(
		batch,
		SystemColumn::RowNumbers,
		Arc::new(UInt64Array::from(vec![100u64, 200, 300])),
	)
	.unwrap();
	frame_of(batch)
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
