// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use super::FieldType;
use crate::value::{
	constraint::{precision::Precision, scale::Scale},
	value_type::ValueType,
};

fn plain(value_type: ValueType) -> FieldType {
	FieldType {
		value_type,
		optional: false,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
	}
}

#[test]
fn from_a_value_type_sets_only_the_value_type() {
	assert_eq!(
		FieldType::from(ValueType::Utf8),
		FieldType {
			value_type: ValueType::Utf8,
			optional: false,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
		}
	);
	assert_eq!(FieldType::from(ValueType::Int32), plain(ValueType::Int32));
}

#[test]
fn optional_text_parses_to_an_optional_bare_type_and_prints_back() {
	// The optional bit must live on the field, never as a wrapper inside value_type.
	let cases = [
		("Option(Utf8)", ValueType::Utf8),
		("Option(Decimal(12, 4))", ValueType::decimal(Precision::new(12), Scale::new(4))),
	];
	for (text, bare) in cases {
		let parsed = FieldType::from_str(text).unwrap();
		assert_eq!(
			parsed,
			FieldType {
				optional: true,
				..plain(bare)
			},
			"{text}"
		);
		assert_eq!(parsed.to_string(), text);
	}
}
