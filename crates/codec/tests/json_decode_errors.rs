// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{panic::catch_unwind, sync::Arc};

use reifydb_codec::{
	frame::Frame,
	json::{
		from::{frames_from_envelope, frames_from_json},
		to::frames_to_json,
	},
	row::{layout::RowLayout, view::Row},
};
use reifydb_testing_flow::rows::normalized_columns;
use reifydb_value::value::{
	Value, datetime::DateTime, digest::Digest, system_columns::SystemColumn, value_type::ValueType,
};
use serde_json::{Value as JsonValue, from_str, json, to_string};
use smallvec::{SmallVec, smallvec};

fn frame(name: &str, value_type: ValueType, value: Value) -> Frame {
	Frame {
		layout: Arc::new(RowLayout::overlay([(name.to_string(), value_type.into())]).unwrap()),
		rows: vec![Row::new(SmallVec::new(), smallvec![value])],
		op: None,
	}
}

fn digest_frame() -> Frame {
	let mut digest = Digest::new(ValueType::Float64, 10_000).unwrap();
	digest.add_value(&Value::float64(1.0)).unwrap();
	let value_type = ValueType::Digest {
		inner: Box::new(ValueType::Float64),
		accuracy: 10_000,
	};
	frame("d", value_type, Value::Digest(Box::new(digest)))
}

fn int32_frame() -> Frame {
	frame("a", ValueType::Int32, Value::Int32(7))
}

fn with_first_cell(frame: Frame, cell: &str) -> String {
	let mut json: JsonValue = from_str(&frames_to_json(&[frame]).unwrap()).unwrap();
	json[0]["columns"][0]["payload"][0] = JsonValue::String(cell.to_string());
	to_string(&json).unwrap()
}

#[test]
fn a_digest_cell_that_is_not_a_digest_is_a_decode_error_not_a_panic() {
	// The decoder already returns a Result, so a bad server payload must come back through it.
	let json = with_first_cell(digest_frame(), "0xzz");

	let result = catch_unwind(|| frames_from_json(&json).map(|frames| frames.len()));

	assert!(matches!(result, Ok(Err(_))), "expected a decode error, got {result:?}");
}

#[test]
fn a_scalar_cell_that_does_not_parse_is_a_decode_error_not_a_default_value() {
	// Replacing an unparsable int32 with 0 hands the caller a value the server never sent.
	let json = with_first_cell(int32_frame(), "not a number");

	let result = frames_from_json(&json)
		.map(|frames| normalized_columns(&frames[0].layout, &frames[0].rows).remove(0).1.remove(0));

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn a_system_timestamp_that_does_not_parse_is_a_decode_error_not_a_dropped_entry() {
	// Dropping one created_at entry shifts every later timestamp onto the wrong row.
	let layout = RowLayout::overlay([
		("a".to_string(), ValueType::Int32.into()),
		(SystemColumn::CreatedAt.name().to_string(), ValueType::DateTime.into()),
	])
	.unwrap();
	let frame = Frame {
		layout: Arc::new(layout),
		rows: vec![Row::new(
			SmallVec::new(),
			smallvec![Value::Int32(7), Value::DateTime(DateTime::from_nanos(1_000))],
		)],
		op: None,
	};
	let mut json: JsonValue = from_str(&frames_to_json(&[frame]).unwrap()).unwrap();
	json[0]["columns"][1]["payload"][0] = JsonValue::String("not a datetime".to_string());

	let result = frames_from_json(&to_string(&json).unwrap()).map(|frames| frames[0].row_count());

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn a_malformed_frames_envelope_is_not_read_as_zero_frames() {
	// An empty result is a valid answer, so a payload that fails to decode must never look like one.
	let body = json!({ "frames": [{ "columns": "not a column list" }] });

	let result = frames_from_envelope(body).map(|frames| frames.len());

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}
