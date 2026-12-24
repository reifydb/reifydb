// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{internal_error, value::rows::typed_column};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn typed(values: Vec<Value>) -> (Option<TypeSpec>, Vec<Value>) {
	let (field_type, values) =
		typed_column(None, values, &|| Fragment::internal("none"), |row, expected, found| {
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

fn typed_or_error(values: Vec<Value>) -> Result<(TypeSpec, Vec<Value>), String> {
	typed_column(None, values, &|| Fragment::internal("none"), |row, expected, found| {
		internal_error!("row {} is a {}, earlier rows typed it {}", row, found, expected)
	})
	.map(|(field_type, values)| {
		(
			TypeSpec {
				value_type: field_type.value_type,
				optional: field_type.optional,
			},
			values,
		)
	})
	.map_err(|error| error.0.code.clone())
}

#[test]
fn a_defined_value_beside_a_typed_none_types_the_column() {
	// The first defined value sets the type, so the none beside it must become a none of that type.
	let (spec, values) = typed_or_error(vec![Value::Int32(1), Value::none_of(ValueType::Int32)]).unwrap();
	assert_eq!(spec, TypeSpec::optional(ValueType::Int32));
	assert_eq!(values, vec![Value::Int32(1), Value::none_of(ValueType::Int32)]);
}

#[test]
fn a_column_of_only_typed_nones_keeps_their_type() {
	// With no defined value the first typed none must set the type, or the column falls back to Any.
	let (spec, values) = typed_or_error(nones_of(ValueType::Int32, 2)).unwrap();
	assert_eq!(spec, TypeSpec::optional(ValueType::Int32));
	assert_eq!(values, nones_of(ValueType::Int32, 2));
}

#[test]
fn a_later_none_of_a_castable_type_takes_the_first_nones_type() {
	// Later nones are cast like values, so a none of utf8 after a none of int32 must become a none of int32.
	let (spec, values) =
		typed_or_error(vec![Value::none_of(ValueType::Int32), Value::none_of(ValueType::Utf8)]).unwrap();
	assert_eq!(spec, TypeSpec::optional(ValueType::Int32));
	assert_eq!(values, nones_of(ValueType::Int32, 2));
}

#[test]
fn a_later_none_of_an_uncastable_type_is_refused() {
	// A none of blob cannot become an int32, so the column must refuse it like a blob value.
	let result = typed_or_error(vec![Value::none_of(ValueType::Int32), Value::none_of(ValueType::Blob)]);
	assert_eq!(result.unwrap_err(), "CAST_001");
}

#[test]
fn a_column_of_plain_nones_stays_optional_any() {
	// Plain nones carry no type, so the column has nothing to adopt and must stay optional Any.
	let (spec, values) = typed_or_error(nones(2)).unwrap();
	assert_eq!(spec, TypeSpec::optional(ValueType::Any));
	assert_eq!(values, nones(2));
}

#[test]
fn a_plain_none_takes_the_type_of_a_later_typed_none() {
	// The type comes from the first typed none wherever it sits, and a plain none before it must adopt it.
	let (spec, values) = typed_or_error(vec![Value::none(), Value::none_of(ValueType::Int32)]).unwrap();
	assert_eq!(spec, TypeSpec::optional(ValueType::Int32));
	assert_eq!(values, nones_of(ValueType::Int32, 2));
}
