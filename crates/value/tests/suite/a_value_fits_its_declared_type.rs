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
	ValueType::List(Box::new(element))
}

fn utf8(text: &str) -> Value {
	Value::Utf8(text.to_string())
}

#[test]
fn an_empty_list_fits_any_list() {
	// An empty list reports List(Any); comparing that type would refuse every empty list a dictionary is given.
	assert!(Value::List(vec![]).fits(&list_of(TypeSpec::bare(ValueType::Utf8))));
}

#[test]
fn a_list_without_a_none_fits_an_optional_element() {
	// A list reports its element optional only when it holds a none, so an exact compare would refuse a valid list.
	assert!(Value::List(vec![utf8("a")]).fits(&list_of(TypeSpec::optional(ValueType::Utf8))));
}

#[test]
fn a_none_element_fits_only_an_optional_element() {
	// A none in a bare element slot is the slot rule broken inside a list; it must never fit.
	assert!(!Value::List(vec![Value::none_of(ValueType::Utf8)]).fits(&list_of(TypeSpec::bare(ValueType::Utf8))));
	assert!(Value::List(vec![Value::none_of(ValueType::Utf8)]).fits(&list_of(TypeSpec::optional(ValueType::Utf8))));
}

#[test]
fn a_list_of_another_element_type_does_not_fit() {
	// A kind-only check would let an Int32 list into a Utf8 list dictionary.
	assert!(!Value::List(vec![Value::Int32(7)]).fits(&list_of(TypeSpec::bare(ValueType::Utf8))));
}

#[test]
fn a_nested_decimal_fits_whatever_its_scale() {
	// A decimal value reports precision MAX, so an exact compare would refuse every decimal inside a list.
	let declared = list_of(TypeSpec::bare(ValueType::decimal(Precision::new(10), Scale::new(2))));
	assert!(Value::List(vec![Value::Decimal(Decimal::from_str("1.5").unwrap())]).fits(&declared));
}

#[test]
fn a_record_fits_only_with_the_same_fields_in_order() {
	// A record whose fields are swapped or renamed must never fit, otherwise a reader takes one field for another.
	let declared = ValueType::Record(vec![
		("a".to_string(), TypeSpec::bare(ValueType::Int32)),
		("b".to_string(), TypeSpec::bare(ValueType::Int32)),
	]);
	let in_order = Value::Record(vec![("a".to_string(), Value::Int32(1)), ("b".to_string(), Value::Int32(2))]);
	let swapped = Value::Record(vec![("b".to_string(), Value::Int32(2)), ("a".to_string(), Value::Int32(1))]);
	assert!(in_order.fits(&declared));
	assert!(!swapped.fits(&declared));
}
