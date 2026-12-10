// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{internal_error, value::rows::typed_column};
use reifydb_value::fragment::Fragment;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

fn typed(values: Vec<Value>) -> (Option<TypeSpec>, Vec<Value>) {
	let (field_type, values) = typed_column(None, values, &|| Fragment::internal("none"), |row, expected, found| {
		internal_error!("row {} is a {}, earlier rows typed it {}", row, found, expected)
	})
	.unwrap();
	(
		Some(TypeSpec {
			value_type: field_type.value_type,
			optional: field_type.optional,
		}),
		values,
	)
}

fn nones(count: usize) -> Vec<Value> {
	vec![Value::none(); count]
}

fn nones_of(ty: ValueType, count: usize) -> Vec<Value> {
	vec![Value::none_of(ty); count]
}

fn option_of(ty: ValueType) -> TypeSpec {
	TypeSpec::optional(ty)
}

#[test]
fn a_none_column_extended_with_int32_becomes_option_int32_with_the_nones_first() {
	// Otherwise the untyped none rows keep the column untyped and the int32 values can not land.
	let (ty, values) = typed([nones(3), vec![Value::Int32(1), Value::Int32(2)]].concat());

	assert_eq!(ty, Some(option_of(ValueType::Int32)));
	assert_eq!(values, [nones_of(ValueType::Int32, 3), vec![Value::Int32(1), Value::Int32(2)]].concat());
}

#[test]
fn an_int32_column_extended_with_a_none_column_stays_int32_with_the_nones_last() {
	// Otherwise the appended none rows arrive untyped and the column stops being int32.
	let (ty, values) = typed([vec![Value::Int32(1), Value::Int32(2)], nones(3)].concat());

	assert_eq!(ty, Some(option_of(ValueType::Int32)));
	assert_eq!(values, [vec![Value::Int32(1), Value::Int32(2)], nones_of(ValueType::Int32, 3)].concat());
}

#[test]
fn appending_a_none_column_and_a_utf8_column_gives_utf8_in_either_order() {
	// Otherwise a batch of only nones next to a utf8 batch fails the append or loses the text.
	let (a, b) = (Value::Utf8("a".to_string()), Value::Utf8("b".to_string()));
	let (none_first_type, none_first) = typed(vec![Value::none(), a.clone(), b.clone()]);
	let (text_first_type, text_first) = typed(vec![a.clone(), b.clone(), Value::none()]);

	let text_none = Value::none_of(ValueType::Utf8);
	assert_eq!(none_first_type, Some(option_of(ValueType::Utf8)));
	assert_eq!(none_first, [text_none.clone(), a.clone(), b.clone()]);
	assert_eq!(text_first_type, Some(option_of(ValueType::Utf8)));
	assert_eq!(text_first, [a, b, text_none]);
}
