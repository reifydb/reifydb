// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::value::column::builder::ColumnBuilder;

fn optional_utf8() -> ValueType {
	ValueType::Option(Box::new(ValueType::Utf8))
}

#[test]
fn an_optional_column_stays_an_option_when_the_first_value_is_present() {
	let mut typed = ColumnBuilder::with_capacity(optional_utf8(), 0);
	typed.push_typed(Value::Utf8("a".to_string()), &optional_utf8()).unwrap();
	assert_eq!(typed.get_type(), optional_utf8(), "declared Option(Utf8) must survive a present first value");

	let mut inferred = ColumnBuilder::with_capacity(optional_utf8(), 0);
	inferred.push_value(Value::Utf8("a".to_string()));
	assert_eq!(inferred.get_type(), optional_utf8(), "push_value must keep the declared Option(Utf8)");
}

#[test]
fn an_optional_column_keeps_its_type_across_every_arrival_order() {
	for order in [[true, false, true], [false, true, false]] {
		let mut buffer = ColumnBuilder::with_capacity(optional_utf8(), 0);
		for present in order {
			let value = if present {
				Value::Utf8("x".to_string())
			} else {
				Value::none_of(ValueType::Utf8)
			};
			buffer.push_typed(value, &optional_utf8()).unwrap();
		}
		assert_eq!(buffer.get_type(), optional_utf8(), "order {order:?} changed the column type");
		assert_eq!(buffer.len(), 3);
	}
}

#[test]
fn a_value_of_the_wrong_type_is_named_rather_than_reaching_an_unimplemented_arm() {
	let mut buffer = ColumnBuilder::with_capacity(optional_utf8(), 0);
	let err = buffer.push_typed(Value::Uint64(7), &optional_utf8()).unwrap_err();
	let message = err.to_string();
	assert!(message.contains("Utf8"), "error must name the declared type, got: {message}");
	assert!(message.contains("Uint64"), "error must name the received type, got: {message}");
}

#[test]
fn a_required_column_refuses_a_none() {
	let mut buffer = ColumnBuilder::with_capacity(ValueType::Utf8, 0);
	assert!(buffer.push_typed(Value::none_of(ValueType::Utf8), &ValueType::Utf8).is_err());
	assert_eq!(buffer.get_type(), ValueType::Utf8, "a refused push must leave the buffer untouched");
	assert_eq!(buffer.len(), 0);
}

#[test]
fn a_none_of_the_wrong_inner_type_is_refused() {
	let mut buffer = ColumnBuilder::with_capacity(optional_utf8(), 0);
	assert!(buffer.push_typed(Value::none_of(ValueType::Uint64), &optional_utf8()).is_err());
	assert_eq!(buffer.len(), 0);
}

#[test]
fn a_required_column_accepts_its_own_type() {
	let mut buffer = ColumnBuilder::with_capacity(ValueType::Uint16, 0);
	buffer.push_typed(Value::Uint16(3), &ValueType::Uint16).unwrap();
	assert_eq!(buffer.get_type(), ValueType::Uint16);
	assert_eq!(buffer.len(), 1);
}
