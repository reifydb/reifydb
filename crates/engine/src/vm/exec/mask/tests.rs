// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::{
	batch::batch,
	column::{builder::ColumnBuilder, scatter::scatter_merge},
};
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

use super::*;
use crate::vm::exec::mask::merge::merge_by_mask;

fn int32_column(name: &str, values: &[i32]) -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(ValueType::Int32, values.len());
	for &v in values {
		builder.push(v);
	}
	builder.finish(name)
}

#[test]
fn scatter_merge_all_then() {
	let then_col = int32_column("x", &[10, 20, 30]);
	let else_col = int32_column("x", &[40, 50, 60]);
	let then_mask = BooleanBuffer::from(vec![true, true, true]);
	let else_mask = BooleanBuffer::from(vec![false, false, false]);

	let merged = scatter_merge(
		&ColumnView::try_from(&then_col).unwrap(),
		&ColumnView::try_from(&else_col).unwrap(),
		&then_mask,
		&else_mask,
		3,
		"x",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();
	assert_eq!(merged.get_value(0), Value::Int32(10));
	assert_eq!(merged.get_value(1), Value::Int32(20));
	assert_eq!(merged.get_value(2), Value::Int32(30));
}

#[test]
fn scatter_merge_all_else() {
	let then_col = int32_column("x", &[10, 20, 30]);
	let else_col = int32_column("x", &[40, 50, 60]);
	let then_mask = BooleanBuffer::from(vec![false, false, false]);
	let else_mask = BooleanBuffer::from(vec![true, true, true]);

	let merged = scatter_merge(
		&ColumnView::try_from(&then_col).unwrap(),
		&ColumnView::try_from(&else_col).unwrap(),
		&then_mask,
		&else_mask,
		3,
		"x",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();
	assert_eq!(merged.get_value(0), Value::Int32(40));
	assert_eq!(merged.get_value(1), Value::Int32(50));
	assert_eq!(merged.get_value(2), Value::Int32(60));
}

#[test]
fn scatter_merge_alternating() {
	let then_col = int32_column("x", &[10, 20, 30, 40]);
	let else_col = int32_column("x", &[90, 80, 70, 60]);
	let then_mask = BooleanBuffer::from(vec![true, false, true, false]);
	let else_mask = BooleanBuffer::from(vec![false, true, false, true]);

	let merged = scatter_merge(
		&ColumnView::try_from(&then_col).unwrap(),
		&ColumnView::try_from(&else_col).unwrap(),
		&then_mask,
		&else_mask,
		4,
		"x",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();
	assert_eq!(merged.get_value(0), Value::Int32(10));
	assert_eq!(merged.get_value(1), Value::Int32(80));
	assert_eq!(merged.get_value(2), Value::Int32(30));
	assert_eq!(merged.get_value(3), Value::Int32(60));
}

#[test]
fn merge_by_mask_selective_update() {
	let existing = batch(vec![int32_column("x", &[1, 2, 3])]).unwrap();
	let new_value = batch(vec![int32_column("x", &[10, 20, 30])]).unwrap();
	let mask = BooleanBuffer::from(vec![true, false, true]);

	let merged = merge_by_mask(&existing, &new_value, &mask).unwrap();
	let col = ColumnView::try_from((merged.column(0), merged.schema_ref().field(0))).unwrap();
	assert_eq!(col.get_value(0), Value::Int32(10));
	assert_eq!(col.get_value(1), Value::Int32(2));
	assert_eq!(col.get_value(2), Value::Int32(30));
}
