// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use super::*;
use crate::value::{Value, decimal::Decimal, dictionary::DictionaryEntryId};

#[test]
fn bare_names_are_the_widest_defaults() {
	assert_eq!(ValueType::from_str("decimal"), Ok(ValueType::decimal(Precision::new(76), Scale::new(10))));
	assert_eq!(ValueType::DECIMAL.to_string(), "Decimal");
	assert_eq!(ValueType::decimal(Precision::new(10), Scale::new(2)).to_string(), "Decimal(10, 2)");
	assert_eq!(ValueType::decimal(Precision::new(76), Scale::new(2)).to_string(), "Decimal(76, 2)");
}

#[test]
fn every_displayed_type_parses_back_to_itself() {
	let types = vec![
		ValueType::Int32,
		ValueType::DECIMAL,
		ValueType::decimal(Precision::new(10), Scale::new(2)),
		ValueType::list(TypeSpec::optional(ValueType::Int64)),
		ValueType::enum_named("color"),
		ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)),
		ValueType::dictionary_id(TypeSpec::optional(ValueType::Int32)),
		ValueType::list_of(ValueType::list_of(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))),
		ValueType::tuple(vec![
			TypeSpec::bare(ValueType::Int8),
			TypeSpec::bare(ValueType::decimal(Precision::new(5), Scale::new(1))),
		]),
		ValueType::tuple(Vec::new()),
		ValueType::record(vec![
			("a".to_string(), TypeSpec::bare(ValueType::Utf8)),
			("b".to_string(), TypeSpec::bare(ValueType::list_of(ValueType::Uint16))),
		]),
		ValueType::record(vec![(
			"nested".to_string(),
			TypeSpec::optional(ValueType::tuple(vec![TypeSpec::bare(ValueType::enum_named("shape"))])),
		)]),
		ValueType::record(Vec::new()),
		ValueType::digest(ValueType::Float64, 5_000_000),
		ValueType::digest(ValueType::Float64, 950_000),
	];
	for ty in types {
		assert_eq!(ValueType::from_str(&ty.to_string()), Ok(ty.clone()), "{ty}");
	}
}

#[test]
fn every_nested_type_displays_with_its_inner_types() {
	// Printing a nested type without its inner type would lose what the column holds.
	assert_eq!(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)).to_string(), "DictionaryId(Utf8)");
	assert_eq!(ValueType::list_of(ValueType::Int64).to_string(), "List(Int64)");
	assert_eq!(ValueType::enum_named("color").to_string(), "Enum(color)");
	assert_eq!(
		ValueType::record(vec![("a".to_string(), TypeSpec::optional(ValueType::Utf8))]).to_string(),
		"Record(a: Option(Utf8))"
	);
	assert_eq!(
		ValueType::tuple(vec![TypeSpec::bare(ValueType::Int8), TypeSpec::bare(ValueType::Bool)]).to_string(),
		"Tuple(Int8, Bool)"
	);
	assert_eq!(ValueType::digest(ValueType::Duration, 10_000).to_string(), "Digest(Duration, 0.01)");
	assert_eq!(
		ValueType::from_str("DictionaryId(Utf8)"),
		Ok(ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)))
	);
}

#[test]
fn a_dictionary_id_without_its_decoded_type_is_rejected() {
	// A bare DictionaryId would come back as a type that no longer says what the id means.
	assert_eq!(ValueType::from_str("DictionaryId"), Err(()));
	assert_eq!(ValueType::from_str("DictionaryId()"), Err(()));
}

#[test]
fn an_empty_list_reports_its_declared_element_type() {
	// Falling back to the first item would make an empty list report List(Any).
	let empty = Value::list(Vec::new(), TypeSpec::bare(ValueType::Int64));
	assert_eq!(empty.get_type(), ValueType::list_of(ValueType::Int64));
	let record = Value::record(Vec::new(), Vec::new());
	assert_eq!(record.get_type(), ValueType::record(Vec::new()));
}

#[test]
fn a_composite_value_reports_its_declared_type_not_its_items() {
	// Rebuilding the type from items would drop an optional element declared on the column.
	let list = Value::list(vec![Value::Int64(1)], TypeSpec::optional(ValueType::Int64));
	assert_eq!(list.get_type(), ValueType::list(TypeSpec::optional(ValueType::Int64)));
	let id = Value::dictionary_id(DictionaryEntryId::U32(3), TypeSpec::bare(ValueType::Utf8));
	assert_eq!(id.get_type(), ValueType::dictionary_id(TypeSpec::bare(ValueType::Utf8)));
	let tuple = Value::tuple(vec![Value::Bool(true)], vec![TypeSpec::bare(ValueType::Bool)]);
	assert_eq!(tuple.get_type(), ValueType::tuple(vec![TypeSpec::bare(ValueType::Bool)]));
}

#[test]
fn a_malformed_composite_is_rejected_not_guessed() {
	assert_eq!(ValueType::from_str("Option(Int32, Int64)"), Err(()));
	assert_eq!(ValueType::from_str("Decimal(10)"), Err(()));
	assert_eq!(ValueType::from_str("Decimal(10, x)"), Err(()));
	assert_eq!(ValueType::from_str("Digest(Float64, 0.1234567)"), Err(()));
	assert_eq!(ValueType::from_str("Utf8(32)"), Err(()));
}

#[test]
fn width_switches_from_sixteen_to_thirty_two_bytes_past_precision_thirty_eight() {
	assert_eq!(ValueType::decimal(Precision::new(38), Scale::new(2)).size(), 16);
	assert_eq!(ValueType::decimal(Precision::new(39), Scale::new(2)).size(), 32);
}

#[test]
fn precision_and_scale_are_read_from_the_family_only() {
	assert_eq!(ValueType::DECIMAL.precision(), Some(Precision::MAX));
	assert_eq!(ValueType::DECIMAL.scale(), Some(Scale::new(10)));
	assert_eq!(ValueType::Int128.precision(), None);
	assert_eq!(ValueType::Float64.scale(), None);
}

#[test]
fn a_decimal_literal_reports_its_smallest_fit_precision() {
	// A guessed Precision::MAX would make every literal look like decimal(76, s) and lose its exact type.
	let decimal = Decimal::from_str("1.50").unwrap();
	assert_eq!(ValueType::from(&Value::Decimal(decimal)), ValueType::decimal(Precision::new(3), Scale::new(2)));
	let fraction = Decimal::from_str("0.05").unwrap();
	assert_eq!((fraction.precision(), fraction.scale()), (Precision::new(2), 2));
	assert_eq!(Decimal::from(1234i32).precision(), Precision::new(4));
	assert_eq!(Decimal::zero().precision(), Precision::new(1));
}
