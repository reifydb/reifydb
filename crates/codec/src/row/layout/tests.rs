// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};
use smallvec::{SmallVec, smallvec};

use crate::row::{
	layout::RowLayout,
	view::{Row, RowOverlayIndex, RowSlot},
};

fn typed(value_type: ValueType) -> FieldType {
	FieldType::from(value_type)
}

#[test]
fn an_overlay_layout_gives_each_column_the_overlay_slot_of_its_position() {
	// A slot off by one or shared between columns would read another column's value.
	let layout = RowLayout::overlay([
		("a".to_string(), typed(ValueType::Int32)),
		("#rownum".to_string(), typed(ValueType::Uint64)),
		("b".to_string(), typed(ValueType::Utf8)),
	])
	.unwrap();
	let slots: Vec<RowSlot> = layout.columns().iter().map(|column| column.slot).collect();
	assert_eq!(slots, [overlay_slot(0), overlay_slot(1), overlay_slot(2)]);
	assert_eq!(layout.position("b"), Some(2));
	assert_eq!(layout.position("c"), None);
	let row = Row::new(SmallVec::new(), smallvec![Value::Int32(1), Value::Uint64(9), Value::Utf8("x".to_string())]);
	assert_eq!(layout.values(&row).to_vec(), [Value::Int32(1), Value::Uint64(9), Value::Utf8("x".to_string())]);
}

#[test]
fn user_columns_leave_out_system_columns() {
	// A system column counted as a user column would show up in results and in field access.
	let layout = RowLayout::overlay([
		("#rownum".to_string(), typed(ValueType::Uint64)),
		("a".to_string(), typed(ValueType::Int32)),
	])
	.unwrap();
	let names: Vec<&str> = layout.user_columns().map(|column| column.name.as_str()).collect();
	assert_eq!(names, ["a"]);
	assert!(!layout.is_empty());
	assert!(RowLayout::empty().is_empty());
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}
