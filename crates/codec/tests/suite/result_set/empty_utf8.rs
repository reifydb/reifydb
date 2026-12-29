// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::{
	ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions,
};
use reifydb_value::value::{Value, value_type::ValueType};

use crate::result_set::common::{ColumnData, data, optional, result_set_of, view_at};

// An empty string is a value, not an absent one. The binary result set carries presence in the none bitmap,
// so a Some("") and a None must come back apart however the column was encoded.

fn column(values: Vec<&str>, defined: &[bool]) -> ColumnData {
	optional(data(ValueType::Utf8, values.into_iter().map(|v| Value::Utf8(v.to_string()))), defined)
}

fn round_trip(input: ColumnData, options: &EncodeOptions) -> ResultSet {
	let result_set = result_set_of(vec![("value", input)]);
	let bytes = encode_result_sets(&[result_set], options).expect("encode failed");
	let mut result_sets = decode_result_sets(&bytes).expect("decode failed");
	assert_eq!(result_sets.len(), 1);
	result_sets.remove(0)
}

#[test]
fn an_empty_string_and_a_none_stay_apart_through_a_round_trip() {
	let result_set = round_trip(column(vec!["", ""], &[true, false]), &EncodeOptions::none());
	let decoded = view_at(&result_set, 0);

	assert_eq!(decoded.get_value(0), Value::Utf8(String::new()));
	assert_eq!(decoded.get_value(1), Value::none_of(ValueType::Utf8));
}

#[test]
fn an_empty_string_and_a_none_stay_apart_under_the_fast_encoding() {
	// The fast options let the encoder pick dictionary or run-length coding, where an empty string and
	// an absent value can share a slot unless presence is carried separately.
	let result_set = round_trip(column(vec!["", "", "a"], &[true, false, true]), &EncodeOptions::fast());
	let decoded = view_at(&result_set, 0);

	assert_eq!(decoded.get_value(0), Value::Utf8(String::new()));
	assert_eq!(decoded.get_value(1), Value::none_of(ValueType::Utf8));
	assert_eq!(decoded.get_value(2), Value::Utf8("a".to_string()));
}

#[test]
fn a_column_of_only_empty_strings_carries_no_none() {
	let result_set = round_trip(column(vec!["", ""], &[true, true]), &EncodeOptions::none());
	let decoded = view_at(&result_set, 0);

	assert_eq!(decoded.get_value(0), Value::Utf8(String::new()));
	assert_eq!(decoded.get_value(1), Value::Utf8(String::new()));
}
