// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_value::value::{Value, column_view::ColumnView, value_type::ValueType};

use super::{split_nulls, with_nulls};
use crate::value::column::{
	factory,
	factory::{any_optional, int32, none},
};

#[test]
fn split_then_with_nulls_round_trips_an_optional_column() {
	let column = masked(factory::int32("a", [1, 2]), BooleanBuffer::from(vec![true, false]));

	let (bare, nulls) = split_nulls(column).unwrap();
	assert!(!bare.0.is_nullable());
	assert_eq!(ColumnView::try_from(&bare).unwrap().get_type(), ValueType::Int32);

	let restored = with_nulls(bare, nulls.unwrap()).unwrap();
	let view = ColumnView::try_from(&restored).unwrap();
	assert_eq!(view.get_type(), ValueType::Option(Box::new(ValueType::Int32)));
	assert_eq!(view.get_value(0), Value::Int32(1));
	assert_eq!(view.get_value(1), Value::none_of(ValueType::Int32));
}

#[test]
fn split_keeps_the_nulls_inside_an_any_column() {
	let column = any_optional("a", [Some(Value::Int32(1)), None]);

	let (kept, nulls) = split_nulls(column).unwrap();

	assert!(nulls.is_some());
	assert_eq!(ColumnView::try_from(&kept).unwrap().get_value(1), Value::none_of(ValueType::Any));
}

#[test]
fn split_reports_all_valid_nulls_for_a_nullable_column_without_a_buffer() {
	let column = with_nulls(int32("a", [1, 2]), NullBuffer::new_valid(2)).unwrap();

	let (bare, nulls) = split_nulls(column).unwrap();

	assert!(!bare.0.is_nullable());
	assert_eq!(nulls.map(|nulls| nulls.null_count()), Some(0));
}

#[test]
fn with_nulls_keeps_existing_none_rows() {
	let column = masked(factory::int32("a", [1, 2, 3]), BooleanBuffer::from(vec![false, true, true]));

	let merged = with_nulls(column, NullBuffer::new(BooleanBuffer::from(vec![true, true, false]))).unwrap();

	let view = ColumnView::try_from(&merged).unwrap();
	assert_eq!(view.get_value(0), Value::none_of(ValueType::Int32));
	assert_eq!(view.get_value(1), Value::Int32(2));
	assert_eq!(view.get_value(2), Value::none_of(ValueType::Int32));
}

#[test]
fn split_keeps_a_none_column_whole() {
	let (kept, nulls) = split_nulls(none("a", 2)).unwrap();

	assert!(ColumnView::try_from(&kept).unwrap().is_none());
	assert_eq!(nulls.map(|nulls| nulls.null_count()), Some(2));
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
