// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	json::{from::result_sets_from_json, to::convert_result_sets},
	result_set::{ResultSet, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_core::rows::typed_columns;
use reifydb_value::value::{
	Value,
	value_type::{ValueType, field::FieldType},
};
use serde_json::{json, to_string, to_value};
use smallvec::{SmallVec, smallvec};

fn option_int32(values: Vec<Option<i32>>) -> ResultSet {
	let field_type = FieldType {
		optional: true,
		..FieldType::from(ValueType::Int32)
	};
	let layout = RowLayout::overlay([("c".to_string(), field_type)]).unwrap();
	let rows = values
		.into_iter()
		.map(|value| value.map_or(Value::none_of(ValueType::Int32), Value::Int32))
		.map(|value| Row::new(SmallVec::new(), smallvec![value]))
		.collect();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

fn layers((_, optional, values): &(ValueType, bool, Vec<Value>)) -> Vec<Vec<bool>> {
	match optional {
		true => vec![values.iter().map(|value| !matches!(value, Value::None { .. })).collect()],
		false => Vec::new(),
	}
}

fn decode_single(json: &str) -> ResultSet {
	let mut result_sets = result_sets_from_json(json).expect("from_json failed");
	assert_eq!(result_sets.len(), 1);
	result_sets.remove(0)
}

fn view(result_set: &ResultSet) -> (ValueType, bool, Vec<Value>) {
	let (_, field_type, values) = typed_columns(&result_set.layout, &result_set.rows).remove(0);
	(field_type.value_type, field_type.optional, values)
}

fn assert_depth_two_rejected(json: &str) {
	let message = result_sets_from_json(json)
		.map(|result_sets| result_sets.len())
		.expect_err("depth two must not decode")
		.to_string();
	assert!(message.contains("`Option` cannot hold an optional type"), "unexpected error: {message}");
}

#[test]
fn option_int32_writes_the_bare_marker_at_the_outer_layer() {
	let response = convert_result_sets(&[option_int32(vec![Some(1), None, Some(3)])]).unwrap();
	let column = &response[0].columns[0];
	assert_eq!(to_value(&column.r#type).unwrap(), json!({"id": "Option", "underlying": {"id": "Int32"}}));
	assert_eq!(column.payload, vec!["1", "\u{27EA}none\u{27EB}", "3"]);

	let result_set = decode_single(&to_string(&response).unwrap());
	let decoded = view(&result_set);
	assert_eq!(decoded.0, ValueType::Int32);
	assert!(decoded.1);
	assert_eq!(layers(&decoded), vec![vec![true, false, true]]);
	assert_eq!(decoded.2[0], Value::Int32(1));
	assert_eq!(decoded.2[1], Value::none_of(ValueType::Int32));
	assert_eq!(decoded.2[2], Value::Int32(3));
}

#[test]
fn a_fully_populated_option_column_keeps_its_option_type() {
	let response = convert_result_sets(&[option_int32(vec![Some(1), Some(2), Some(3)])]).unwrap();
	assert_eq!(response[0].columns[0].payload, vec!["1", "2", "3"]);

	let result_set = decode_single(&to_string(&response).unwrap());
	let decoded = view(&result_set);
	assert_eq!(decoded.0, ValueType::Int32);
	assert!(decoded.1);
	assert_eq!(layers(&decoded), vec![vec![true, true, true]]);

	// A fully populated depth two column must be rejected too, never flattened to one layer.
	let nested = r#"[{"columns":[{"name":"c","type":{"id":"Option","underlying":{"id":"Option","underlying":{"id":"Int32"}}},"payload":["1","2"]}]}]"#;
	assert_depth_two_rejected(nested);
}

#[test]
fn a_none_marker_on_a_bare_int32_column_is_a_decode_error() {
	// A bare column cannot hold none, so reading the marker as none would invent a value the type forbids.
	let json = r#"[{"columns":[{"name":"c","type":{"id":"Int32"},"payload":["1","⟪none⟫"]}]}]"#;
	let message = result_sets_from_json(json)
		.map(|result_sets| result_sets.len())
		.expect_err("a bare column must refuse the marker")
		.to_string();
	assert!(message.contains("none marker for non-Option type Int32"), "unexpected error: {message}");
}
