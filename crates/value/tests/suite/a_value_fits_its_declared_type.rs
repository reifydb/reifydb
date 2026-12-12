// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_value::value::{
	Value,
	constraint::{precision::Precision, scale::Scale},
	decimal::Decimal,
	value_type::{ValueType, type_spec::TypeSpec},
};

fn list_of(element: TypeSpec) -> ValueType {
	ValueType::list(element)
}

fn utf8_list(items: Vec<Value>) -> Value {
	Value::list(items, TypeSpec::bare(ValueType::Utf8))
}

fn utf8(text: &str) -> Value {
	Value::Utf8(text.to_string())
}

#[test]
fn an_empty_list_fits_any_list() {
	// An empty list has no item to refuse, so it must fit the declared list.
	assert!(utf8_list(vec![]).fits(&list_of(TypeSpec::bare(ValueType::Utf8))));
}

#[test]
fn a_list_without_a_none_fits_an_optional_element() {
	// A list typed with a bare element must fit an optional element slot, so an exact compare would refuse a valid
	// list.
	assert!(utf8_list(vec![utf8("a")]).fits(&list_of(TypeSpec::optional(ValueType::Utf8))));
}

#[test]
fn a_none_element_fits_only_an_optional_element() {
	// A none in a bare element slot is the slot rule broken inside a list; it must never fit.
	let holding_none = Value::list(vec![Value::none_of(ValueType::Utf8)], TypeSpec::optional(ValueType::Utf8));
	assert!(!holding_none.fits(&list_of(TypeSpec::bare(ValueType::Utf8))));
	assert!(holding_none.fits(&list_of(TypeSpec::optional(ValueType::Utf8))));
}

#[test]
fn a_list_of_another_element_type_does_not_fit() {
	// A kind-only check would let an Int32 list into a Utf8 list dictionary.
	let int32_list = Value::list(vec![Value::Int32(7)], TypeSpec::bare(ValueType::Int32));
	assert!(!int32_list.fits(&list_of(TypeSpec::bare(ValueType::Utf8))));
}

#[test]
fn a_nested_decimal_fits_whatever_its_scale() {
	// A decimal of another precision and scale must fit, otherwise an exact compare refuses every decimal inside a
	// list.
	let declared = list_of(TypeSpec::bare(ValueType::decimal(Precision::new(10), Scale::new(2))));
	let element = TypeSpec::bare(ValueType::decimal(Precision::new(2), Scale::new(1)));
	assert!(Value::list(vec![Value::Decimal(Decimal::from_str("1.5").unwrap())], element).fits(&declared));
}

#[test]
fn a_record_fits_only_with_the_same_fields_in_order() {
	// A record whose fields are swapped or renamed must never fit, otherwise a reader takes one field for another.
	let field = |name: &str| (name.to_string(), TypeSpec::bare(ValueType::Int32));
	let declared = ValueType::record(vec![field("a"), field("b")]);
	let in_order = Value::record(
		vec![("a".to_string(), Value::Int32(1)), ("b".to_string(), Value::Int32(2))],
		vec![field("a"), field("b")],
	);
	let swapped = Value::record(
		vec![("b".to_string(), Value::Int32(2)), ("a".to_string(), Value::Int32(1))],
		vec![field("b"), field("a")],
	);
	assert!(in_order.fits(&declared));
	assert!(!swapped.fits(&declared));
}
