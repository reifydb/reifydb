// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions, rows::Rows},
	row::layout::rows_layout,
};
use reifydb_testing_core::rows::{layout_of, rows_of};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		change_op::ChangeOp,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::ClientResponse;
use crate::{
	ChangeKind,
	session::parse_query_response,
	ws::client::wire::{changes_from_rbcf, query_response_from_rbcf},
};

fn update_result_set(id: i32) -> ResultSet {
	int32_result_set("id", id).with_op(ChangeOp::Update)
}

fn rbcf(result_sets: &[ResultSet]) -> Vec<u8> {
	encode_result_sets(result_sets, &EncodeOptions::default()).unwrap()
}

fn corrupt_rbcf() -> Vec<u8> {
	let mut bytes = rbcf(&[update_result_set(7)]);
	bytes.truncate(bytes.len() / 2);
	bytes
}

#[test]
fn corrupt_change_result_set_reaches_the_subscriber_as_a_decode_error() {
	// A change result set that fails to decode must surface its error, never pass as an empty change.
	let (changes, decode_error) = changes_from_rbcf(&corrupt_rbcf());

	assert!(decode_error.is_some(), "a failed decode must carry its error");
	assert!(changes.is_empty());
}

#[test]
fn valid_change_result_set_decodes_to_its_changes_with_no_error() {
	// A clean change result set must keep its rows and op, otherwise the error path swallowed a good change.
	let (changes, decode_error) = changes_from_rbcf(&rbcf(&[update_result_set(7)]));

	assert_eq!(decode_error, None);
	assert_eq!(changes.len(), 1);
	assert_eq!(changes[0].kind, ChangeKind::Update);
	let id = result_set_column(&changes[0].result_set, "id")
		.expect("the id column reads")
		.expect("the id column decodes");
	assert_eq!(id[0].clone(), Value::Int32(7));
}

#[test]
fn corrupt_query_response_completes_the_request_with_a_decode_error() {
	// A response that fails to decode must fail the waiting request, never leave it waiting forever.
	let response = match query_response_from_rbcf("req-1".to_string(), &corrupt_rbcf(), None) {
		ClientResponse::Json(response) => response,
		ClientResponse::ResultSets(..) => panic!("a failed decode must not complete as result sets"),
	};

	assert_eq!(response.id, "req-1");
	match parse_query_response(*response) {
		Err(error) => assert_eq!(error.0.code, "DECODE"),
		Ok(_) => panic!("a failed decode must reach the caller as an error"),
	}
}

#[test]
fn valid_query_response_completes_the_request_with_its_result_sets() {
	// A clean response must complete as result sets, otherwise every binary query would fail.
	let expected = vec![update_result_set(7)];

	match query_response_from_rbcf("req-1".to_string(), &rbcf(&expected), None) {
		ClientResponse::ResultSets(result_sets, _) => assert_eq!(result_sets, expected),
		ClientResponse::Json(_) => panic!("a clean decode must complete as result sets"),
	}
}

use reifydb_codec::json::to::convert_result_sets;
use serde_json::{Value as JsonValue, json};

use crate::{WireChangeEntry, WireChangePayload, ws::client::wire::change_entries_from_json};

fn malformed_body() -> JsonValue {
	json!({ "results": [{ "columns": "not a column list" }] })
}

fn valid_body() -> JsonValue {
	let result_set = int32_result_set("id", 7).with_op(ChangeOp::Update);
	json!({ "results": convert_result_sets(&[result_set]).expect("the result set converts") })
}

fn entry(ephemeral_subscription_id: &str, body: JsonValue) -> WireChangeEntry {
	WireChangeEntry {
		ephemeral_subscription_id: ephemeral_subscription_id.to_string(),
		content_type: "application/vnd.reifydb.results".to_string(),
		body,
	}
}

fn change(entries: Vec<WireChangeEntry>) -> WireChangePayload {
	WireChangePayload {
		entries,
	}
}

#[test]
fn a_malformed_json_change_reaches_the_subscriber_as_a_decode_error() {
	// An empty change is a valid delivery, so a body that fails to decode must carry its error.
	let payloads = change_entries_from_json(change(vec![entry("sub-1", malformed_body())]));

	assert!(payloads[0].decode_error.is_some(), "a failed decode must carry its error");
	assert!(payloads[0].changes.is_empty());
}

#[test]
fn a_valid_json_change_decodes_with_no_error() {
	// A clean change must keep its rows, otherwise the error path swallowed a good change.
	let payloads = change_entries_from_json(change(vec![entry("sub-1", valid_body())]));

	assert_eq!(payloads[0].decode_error, None);
	assert_eq!(payloads[0].changes.len(), 1);
}

#[test]
fn a_malformed_json_entry_carries_its_own_decode_error() {
	// One entry that fails to decode must say so on itself, never on its neighbour or as an empty change.
	let payloads =
		change_entries_from_json(change(vec![entry("sub-1", valid_body()), entry("sub-2", malformed_body())]));

	assert_eq!(payloads[0].decode_error, None, "the clean entry must decode on its own");
	assert_eq!(payloads[0].changes.len(), 1);
	assert!(payloads[1].decode_error.is_some(), "a failed decode must carry its error");
	assert!(payloads[1].changes.is_empty());
}

fn int32_result_set(name: &str, value: i32) -> ResultSet {
	let layout = layout_of(&[(name, TypeSpec::bare(ValueType::Int32))]);
	let rows = rows_of(&layout, vec![vec![(name, Value::Int32(value))]]);
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}

fn result_set_column(result_set: &ResultSet, name: &str) -> Result<Option<Vec<Value>>, ValueError> {
	let layout = rows_layout(&result_set.layout, &result_set.rows)?;
	let Some(column) = layout.columns().iter().find(|column| column.name == name) else {
		return Ok(None);
	};
	Ok(Some(result_set.rows.iter().map(|row| row.value(column.slot)).collect()))
}
