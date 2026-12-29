// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{panic::catch_unwind, sync::Arc};

use reifydb_codec::{
	json::{
		from::{result_sets_from_envelope, result_sets_from_json},
		to::result_sets_to_json,
	},
	result_set::{ResultSet, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_core::rows::normalized_columns;
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	digest::Digest,
	system_columns::SystemColumn,
	value_type::{ValueType, scalar::ScalarType},
};
use serde_json::{Value as JsonValue, from_str, json, to_string};
use smallvec::{SmallVec, smallvec};

fn result_set(name: &str, value_type: ValueType, value: Value) -> ResultSet {
	ResultSet {
		layout: Arc::new(RowLayout::overlay([(name.to_string(), value_type.into())]).unwrap()),
		rows: Rows::new(vec![Row::new(SmallVec::new(), smallvec![value])]),
		op: None,
	}
}

fn digest_result_set() -> ResultSet {
	let mut digest = Digest::new(ScalarType::Float64, 10_000).unwrap();
	digest.add_value(&Value::float64(1.0)).unwrap();
	let value_type = ValueType::digest(ScalarType::Float64, 10_000);
	result_set("d", value_type, Value::Digest(Box::new(digest)))
}

fn int32_result_set() -> ResultSet {
	result_set("a", ValueType::Int32, Value::Int32(7))
}

fn with_first_cell(result_set: ResultSet, cell: &str) -> String {
	let mut json: JsonValue = from_str(&result_sets_to_json(&[result_set]).unwrap()).unwrap();
	json[0]["columns"][0]["payload"][0] = JsonValue::String(cell.to_string());
	to_string(&json).unwrap()
}

#[test]
fn a_digest_cell_that_is_not_a_digest_is_a_decode_error_not_a_panic() {
	// The decoder already returns a Result, so a bad server payload must come back through it.
	let json = with_first_cell(digest_result_set(), "0xzz");

	let result = catch_unwind(|| result_sets_from_json(&json).map(|result_sets| result_sets.len()));

	assert!(matches!(result, Ok(Err(_))), "expected a decode error, got {result:?}");
}

#[test]
fn a_scalar_cell_that_does_not_parse_is_a_decode_error_not_a_default_value() {
	// Replacing an unparsable int32 with 0 hands the caller a value the server never sent.
	let json = with_first_cell(int32_result_set(), "not a number");

	let result = result_sets_from_json(&json).map(|result_sets| {
		normalized_columns(&result_sets[0].layout, &result_sets[0].rows).remove(0).1.remove(0)
	});

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn a_system_timestamp_that_does_not_parse_is_a_decode_error_not_a_dropped_entry() {
	// Dropping one #time entry shifts every later timestamp onto the wrong row.
	let layout = RowLayout::overlay([
		("a".to_string(), ValueType::Int32.into()),
		(SystemColumn::Time.name().to_string(), ValueType::DateTime.into()),
	])
	.unwrap();
	let result_set = ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(vec![Row::new(
			SmallVec::new(),
			smallvec![Value::Int32(7), Value::DateTime(DateTime::from_nanos(1_000))],
		)]),
		op: None,
	};
	let mut json: JsonValue = from_str(&result_sets_to_json(&[result_set]).unwrap()).unwrap();
	json[0]["columns"][1]["payload"][0] = JsonValue::String("not a datetime".to_string());

	let result = result_sets_from_json(&to_string(&json).unwrap()).map(|result_sets| result_sets[0].row_count());

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn a_malformed_results_envelope_is_not_read_as_zero_result_sets() {
	// An empty result is a valid answer, so a payload that fails to decode must never look like one.
	let body = json!({ "results": [{ "columns": "not a column list" }] });

	let result = result_sets_from_envelope(body).map(|result_sets| result_sets.len());

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}
