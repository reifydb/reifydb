// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_value::{
	fragment::Fragment,
	value::{Value, column_view::ColumnView, value_type::ValueType},
};

use super::cast_column_data;
use crate::value::{cast::convert::TargetConvert, column::builder::ColumnBuilder};

fn optional_int32_with_a_gap() -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int32)), 3);
	builder.push_value(Value::Int32(7));
	builder.push_none();
	builder.push_value(Value::Int32(9));
	builder.finish("n")
}

#[test]
fn a_nullable_column_cast_to_its_own_type_is_not_copied() {
	let input = optional_int32_with_a_gap();
	let view = ColumnView::try_from(&input).unwrap();
	let target = view.get_type();
	let (field, array) = cast_column_data(
		TargetConvert {
			target: None,
		},
		&view,
		target.clone(),
		|| Fragment::None,
	)
	.unwrap();

	assert_eq!(
		array.to_data().buffers()[0].as_ptr(),
		input.1.to_data().buffers()[0].as_ptr(),
		"an equal-type cast must hand back the same values buffer, not a copy"
	);
	let cast = ColumnView::try_from((&array, field.as_ref())).unwrap();
	assert_eq!(cast.get_type(), target);
	assert_eq!(cast.get_value(0), Value::Int32(7));
	assert!(cast.none_at(1), "the gap must survive as none");
	assert_eq!(cast.get_value(2), Value::Int32(9));
}

#[test]
fn a_nullable_column_cast_to_a_wider_type_is_still_converted() {
	let input = optional_int32_with_a_gap();
	let view = ColumnView::try_from(&input).unwrap();
	let target = ValueType::Option(Box::new(ValueType::Int64));
	let (field, array) = cast_column_data(
		TargetConvert {
			target: None,
		},
		&view,
		target,
		|| Fragment::None,
	)
	.unwrap();

	let cast = ColumnView::try_from((&array, field.as_ref())).unwrap();
	assert_eq!(cast.get_value(0), Value::Int64(7));
	assert!(cast.none_at(1), "the gap must survive the cast");
	assert_eq!(cast.get_value(2), Value::Int64(9));
}
