// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use postcard::{from_bytes, to_allocvec};

use super::FieldType;
use crate::value::{
	constraint::{bytes::FieldBytes, precision::Precision, scale::Scale},
	dictionary::DictionaryId,
	sumtype::SumTypeId,
	value_type::ValueType,
};

fn plain(value_type: ValueType) -> FieldType {
	FieldType {
		value_type,
		optional: false,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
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
			none_only: false,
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

#[test]
fn the_none_only_mark_never_reaches_stored_bytes() {
	// Column blocks on disk hold this type, so one extra byte would make every old block unreadable.
	let stored = to_allocvec(&(ValueType::Any, true, None::<FieldBytes>, None::<DictionaryId>, None::<SumTypeId>))
		.unwrap();
	assert_eq!(to_allocvec(&FieldType::none_only()).unwrap(), stored);
	assert_eq!(to_allocvec(&FieldType::optional_any()).unwrap(), stored);
	assert_eq!(from_bytes::<FieldType>(&stored).unwrap(), FieldType::optional_any());
}
