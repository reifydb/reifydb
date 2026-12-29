// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	json::{
		from::{parse_json_value, parse_value},
		none_marker,
		to::convert_result_sets,
	},
	result_set::{ResultSet, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};
use smallvec::{SmallVec, smallvec};

// An empty string is a value. A column holding one must stay distinguishable from a column holding
// nothing, on the wire and back, or every empty cell silently reads as absent.

fn option_utf8() -> TypeSpec {
	TypeSpec::optional(ValueType::Utf8)
}

fn result_set_with(values: Vec<&str>, defined: &[bool]) -> ResultSet {
	let layout = RowLayout::overlay([(
		"value".to_string(),
		FieldType {
			optional: true,
			..FieldType::from(ValueType::Utf8)
		},
	)])
	.unwrap();
	let rows = values
		.into_iter()
		.zip(defined)
		.map(|(v, &d)| match d {
			true => Value::Utf8(v.to_string()),
			false => Value::none_of(ValueType::Utf8),
		})
		.map(|value| Row::new(SmallVec::new(), smallvec![value]))
		.collect();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

#[test]
fn an_empty_payload_on_an_option_utf8_parses_as_the_empty_string() {
	assert_eq!(parse_value(&option_utf8(), ""), Ok(Value::Utf8(String::new())));
}

#[test]
fn only_the_none_marker_parses_as_none_on_an_option_utf8() {
	assert_eq!(parse_value(&option_utf8(), &none_marker()), Ok(Value::none_of(ValueType::Utf8)));
}

#[test]
fn an_empty_string_and_a_none_render_as_different_payloads() {
	let result_sets = convert_result_sets(&[result_set_with(vec!["", ""], &[true, false])]).unwrap();

	let payload = &result_sets[0].columns[0].payload;
	assert_eq!(payload[0], "", "a present empty string must render as an empty payload");
	assert_eq!(payload[1], none_marker(), "an absent value must render as the none marker");
	assert_ne!(payload[0], payload[1]);
}

#[test]
fn an_empty_string_and_a_none_survive_the_render_and_parse_round_trip() {
	let result_sets = convert_result_sets(&[result_set_with(vec!["", ""], &[true, false])]).unwrap();
	let column = &result_sets[0].columns[0];

	assert_eq!(parse_json_value(&column.r#type.type_spec, &column.payload[0]), Ok(Value::Utf8(String::new())));
	assert_eq!(parse_json_value(&column.r#type.type_spec, &column.payload[1]), Ok(Value::none_of(ValueType::Utf8)));
}
