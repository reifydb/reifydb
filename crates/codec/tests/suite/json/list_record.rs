// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::Frame,
	json::{
		from::{frames_from_json, parse_json_value},
		to::convert_frames,
	},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing::flow::rows::normalized_columns;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
};
use serde_json::json;
use smallvec::{SmallVec, smallvec};

fn list_int32() -> ValueType {
	ValueType::list_of(ValueType::Int32)
}

fn record_region() -> ValueType {
	ValueType::record(vec![
		("name".to_string(), TypeSpec::bare(ValueType::Utf8)),
		("interval".to_string(), TypeSpec::bare(ValueType::Int32)),
	])
}

fn declared(value_type: ValueType) -> FieldType {
	FieldType {
		value_type,
		optional: false,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
	}
}

fn frame(name: &str, field_type: FieldType, value: Value) -> Frame {
	Frame {
		layout: Arc::new(RowLayout::overlay([(name.to_string(), field_type)]).unwrap()),
		rows: vec![Row::new(SmallVec::new(), smallvec![value])],
		op: None,
	}
}

fn first_value(frame: &Frame) -> Value {
	normalized_columns(&frame.layout, &frame.rows).remove(0).1.remove(0)
}

#[test]
fn a_json_array_parses_as_a_list_of_the_declared_element_type() {
	let value = parse_json_value(&TypeSpec::bare(list_int32()), &json!(["1", "2", "3"])).unwrap();
	assert_eq!(value, Value::list_literal(vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)]));
}

#[test]
fn a_json_object_parses_as_a_record_of_the_declared_fields() {
	let value =
		parse_json_value(&TypeSpec::bare(record_region()), &json!({"name": "eu", "interval": "30"})).unwrap();
	assert_eq!(
		value,
		Value::record_literal(vec![
			("name".to_string(), Value::Utf8("eu".to_string())),
			("interval".to_string(), Value::Int32(30)),
		])
	);
}

#[test]
fn a_record_missing_a_declared_field_is_a_decode_error() {
	let err = parse_json_value(&TypeSpec::bare(record_region()), &json!({"name": "eu"})).unwrap_err().to_string();
	assert!(err.contains("interval"), "{err}");
}

#[test]
fn a_scalar_json_string_where_a_list_is_declared_is_a_decode_error() {
	let err = parse_json_value(&TypeSpec::bare(list_int32()), &json!("not a list")).unwrap_err().to_string();
	assert!(err.contains("List"), "{err}");
}

#[test]
fn a_list_of_records_round_trips_as_real_json_structure_not_an_escaped_string() {
	let regions = vec![
		Value::record_literal(vec![
			("name".to_string(), Value::Utf8("eu".to_string())),
			("interval".to_string(), Value::Int32(30)),
		]),
		Value::record_literal(vec![
			("name".to_string(), Value::Utf8("us".to_string())),
			("interval".to_string(), Value::Int32(60)),
		]),
	];
	let frame =
		frame("regions", declared(ValueType::list_of(record_region())), Value::list_literal(regions.clone()));

	let response = convert_frames(&[frame]).unwrap();
	let payload = &response[0].columns[0].payload[0];
	// a list-of-records cell must be a real JSON array of objects, never an escaped JSON string
	assert_eq!(payload, &json!([{"name": "eu", "interval": "30"}, {"name": "us", "interval": "60"}]));

	let json = serde_json::to_string(&response).unwrap();
	let decoded = frames_from_json(&json).unwrap();
	assert_eq!(first_value(&decoded[0]), Value::list_literal(regions));
}

#[test]
fn a_none_list_column_still_renders_as_the_none_marker() {
	let frame = frame(
		"maybe_regions",
		FieldType {
			optional: true,
			..declared(list_int32())
		},
		Value::none_of(list_int32()),
	);

	let response = convert_frames(&[frame]).unwrap();
	assert_eq!(response[0].columns[0].payload[0], json!("⟪none⟫"));

	let json = serde_json::to_string(&response).unwrap();
	let decoded = frames_from_json(&json).unwrap();
	assert_eq!(first_value(&decoded[0]), Value::none_of(list_int32()));
}
