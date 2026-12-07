// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_buffer::{BooleanBuffer, NullBuffer};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	value_type::ValueType,
};

use super::{merge_rows, scatter_merge};
use crate::value::column::{factory, nulls::with_nulls};

#[test]
fn scatter_merge_all_mapped_int32() {
	let a = factory::int32("a", [10, 20, 30, 40]);
	let b = factory::int32("b", [90, 80, 70, 60]);
	let then_mask = BooleanBuffer::from(vec![true, false, true, false]);
	let else_mask = BooleanBuffer::from(vec![false, true, false, true]);

	let merged = scatter_merge(
		&ColumnView::try_from(&a).unwrap(),
		&ColumnView::try_from(&b).unwrap(),
		&then_mask,
		&else_mask,
		4,
		"a",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();
	assert!(matches!(merged.data, ViewData::Int32(_)));
	assert_eq!(merged.get_value(0), Value::Int32(10));
	assert_eq!(merged.get_value(1), Value::Int32(80));
	assert_eq!(merged.get_value(2), Value::Int32(30));
	assert_eq!(merged.get_value(3), Value::Int32(60));
}

#[test]
fn scatter_merge_unmapped_promotes_to_option() {
	let a = factory::int32("a", [10, 20, 30]);
	let b = factory::int32("b", [90, 80, 70]);

	let then_mask = BooleanBuffer::from(vec![true, false, true]);
	let else_mask = BooleanBuffer::from(vec![false, false, false]);

	let merged = scatter_merge(
		&ColumnView::try_from(&a).unwrap(),
		&ColumnView::try_from(&b).unwrap(),
		&then_mask,
		&else_mask,
		3,
		"a",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();
	assert!(merged.logical_nulls().is_some());
	assert_eq!(merged.get_value(0), Value::Int32(10));
	assert_eq!(merged.get_value(1), Value::none_of(ValueType::Int32));
	assert_eq!(merged.get_value(2), Value::Int32(30));
}

#[test]
fn scatter_merge_bool_all_mapped() {
	let a = factory::bool("a", [true, true, false, false]);
	let b = factory::bool("b", [false, false, true, true]);
	let then_mask = BooleanBuffer::from(vec![true, false, true, false]);
	let else_mask = BooleanBuffer::from(vec![false, true, false, true]);

	let merged = scatter_merge(
		&ColumnView::try_from(&a).unwrap(),
		&ColumnView::try_from(&b).unwrap(),
		&then_mask,
		&else_mask,
		4,
		"a",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();
	assert!(matches!(merged.data, ViewData::Bool(_)));
	assert_eq!(merged.get_value(0), Value::Bool(true));
	assert_eq!(merged.get_value(1), Value::Bool(false));
	assert_eq!(merged.get_value(2), Value::Bool(false));
	assert_eq!(merged.get_value(3), Value::Bool(true));
}

#[test]
fn scatter_merge_utf8_uses_generic_fallback() {
	let a = factory::utf8("a", ["a", "b", "c"]);
	let b = factory::utf8("b", ["x", "y", "z"]);
	let then_mask = BooleanBuffer::from(vec![true, false, true]);
	let else_mask = BooleanBuffer::from(vec![false, true, false]);

	let merged = scatter_merge(
		&ColumnView::try_from(&a).unwrap(),
		&ColumnView::try_from(&b).unwrap(),
		&then_mask,
		&else_mask,
		3,
		"a",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();
	assert_eq!(merged.get_value(0), Value::Utf8("a".to_string()));
	assert_eq!(merged.get_value(1), Value::Utf8("y".to_string()));
	assert_eq!(merged.get_value(2), Value::Utf8("c".to_string()));
}
#[test]
fn merge_rows_keeps_the_type_default_under_an_unselected_row() {
	let old = with_nulls(
		factory::utf8("a", ["hidden", "kept"]),
		NullBuffer::new(BooleanBuffer::from(vec![false, true])),
	)
	.unwrap();
	let new = factory::utf8("a", ["fresh", "other"]);
	let mask = BooleanBuffer::from(vec![false, false]);

	let merged =
		merge_rows(&ColumnView::try_from(&old).unwrap(), &ColumnView::try_from(&new).unwrap(), &mask, 2, "a")
			.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();

	let ViewData::Utf8 {
		container,
		..
	} = &merged.data
	else {
		panic!("expected a utf8 column");
	};
	assert_eq!(container.value(0), "");
	assert_eq!(merged.get_value(0), Value::none_of(ValueType::Utf8));
	assert_eq!(merged.get_value(1), Value::Utf8("kept".to_string()));
}

#[test]
fn merge_rows_keeps_an_all_valid_column_nullable() {
	let old = with_nulls(factory::int32("a", [1, 2]), NullBuffer::new_valid(2)).unwrap();
	let new = factory::int32("a", [8, 9]);
	let mask = BooleanBuffer::from(vec![true, false]);

	let merged =
		merge_rows(&ColumnView::try_from(&old).unwrap(), &ColumnView::try_from(&new).unwrap(), &mask, 2, "a")
			.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();

	assert!(merged.is_nullable());
	assert_eq!(merged.get_value(0), Value::Int32(8));
	assert_eq!(merged.get_value(1), Value::Int32(2));
}

#[test]
fn scatter_merge_clamps_inputs_shorter_than_the_total_length() {
	let a = factory::int32("a", [10, 20]);
	let b = factory::int32("b", [90, 80]);
	let then_mask = BooleanBuffer::from(vec![true, false, true]);
	let else_mask = BooleanBuffer::from(vec![false, true, false]);

	let merged = scatter_merge(
		&ColumnView::try_from(&a).unwrap(),
		&ColumnView::try_from(&b).unwrap(),
		&then_mask,
		&else_mask,
		3,
		"a",
	)
	.unwrap();
	let merged = ColumnView::try_from(&merged).unwrap();

	assert_eq!(merged.get_value(0), Value::Int32(10));
	assert_eq!(merged.get_value(1), Value::Int32(80));
	assert_eq!(merged.get_value(2), Value::Int32(0));
}
