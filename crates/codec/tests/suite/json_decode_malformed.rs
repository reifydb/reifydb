// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	json::{
		NONE_MARKER,
		from::{result_sets_from_envelope, result_sets_from_json},
	},
	result_set::ResultSet,
};
use serde_json::{Value as JsonValue, json, to_string};

fn one_column(ty: JsonValue, payload: Vec<String>) -> JsonValue {
	json!([{ "columns": [{ "name": "a", "type": ty, "payload": payload }] }])
}

fn decode(json: JsonValue) -> Result<Vec<ResultSet>, String> {
	result_sets_from_json(&to_string(&json).unwrap()).map_err(|error| error.to_string())
}

#[test]
fn a_none_marker_in_a_non_option_column_is_a_decode_error_not_a_placeholder() {
	// A plain Int32 column has no none, so reading the marker as 0 invents a value the server never sent.
	let result = decode(one_column(json!({"id": "Int32"}), vec![NONE_MARKER.to_string()]));

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn a_none_marker_deeper_than_the_option_column_is_a_decode_error_not_clamped() {
	// Clamping a marker the column cannot hold turns a malformed cell into an outer none without a trace.
	let ty = json!({"id": "Option", "underlying": {"id": "Int32"}});

	let result = decode(one_column(ty, vec!["\u{27EA}none:1\u{27EB}".to_string()]));

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn an_unknown_result_set_op_is_a_decode_error_not_an_absent_op() {
	// An absent op reads as a plain query result set, so an unknown op must not quietly lose the change kind.
	let mut json = one_column(json!({"id": "Int32"}), vec!["7".to_string()]);
	json[0]["op"] = json!(9);

	let result = decode(json).map(|result_sets| result_sets[0].op);

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn an_envelope_without_a_results_key_is_a_decode_error_not_zero_result_sets() {
	// Zero result sets is a valid answer, so an envelope that lost its result sets must never look like one.
	let result = result_sets_from_envelope(json!({ "rows": [] })).map(|result_sets| result_sets.len());

	assert!(result.is_err(), "expected a decode error, got {result:?}");
}

#[test]
fn an_envelope_that_is_not_an_object_is_a_decode_error_not_zero_result_sets() {
	// A bare list or string body is not the results format, so it must not decode as an empty result.
	for body in [json!([]), json!("results"), JsonValue::Null] {
		let result = result_sets_from_envelope(body.clone()).map(|result_sets| result_sets.len());

		assert!(result.is_err(), "expected a decode error for {body}, got {result:?}");
	}
}

#[test]
fn a_decode_error_names_the_column_row_type_and_a_truncated_cell() {
	// Without the column, row and type the caller cannot find the bad cell; an untruncated cell floods the log.
	let long = "x".repeat(10_000);

	let error = decode(one_column(json!({"id": "Int32"}), vec!["7".to_string(), long.clone()])).unwrap_err();

	assert!(error.contains("'a'"), "column missing: {error}");
	assert!(error.contains("row 1"), "row missing: {error}");
	assert!(error.contains("Int32"), "type missing: {error}");
	assert!(error.len() < 400, "cell not truncated, {} bytes", error.len());
}

#[test]
fn an_unknown_result_set_key_is_rejected_by_name() {
	// A result set key the decoder does not know must fail loud, never be dropped as if it carried nothing.
	for key in ["created_at", "updated_at", "row_numbers", "time"] {
		let mut json = one_column(json!({"id": "Int32"}), vec!["7".to_string()]);
		json[0][key] = json!([]);

		let error = decode(json).unwrap_err();

		assert!(error.contains(&format!("unknown field `{key}`")), "{error}");
	}
}
