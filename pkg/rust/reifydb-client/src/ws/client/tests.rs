// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use reifydb_routine_abi::value_call::split_batch;
use std::sync::Arc;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_codec::frame::{encode::encode_frames, options::EncodeOptions};
use reifydb_core::value::{batch::batch, column::factory};
use reifydb_value::value::{Value, diff_type::DiffType};

use super::ClientResponse;
use crate::{
	ChangeKind,
	session::parse_query_response,
	ws::client::wire::{changes_from_rbcf, query_response_from_rbcf},
};

fn update_frame(id: i32) -> Frame {
	frame_from_batch(batch(vec![factory::int32("id", [id])]).expect("an int32 column forms a batch"))
		.with_op(DiffType::Update)
}

fn rbcf(frames: &[Frame]) -> Vec<u8> {
	encode_frames(frames, &EncodeOptions::default()).unwrap()
}

fn corrupt_rbcf() -> Vec<u8> {
	let mut bytes = rbcf(&[update_frame(7)]);
	bytes.truncate(bytes.len() / 2);
	bytes
}

#[test]
fn corrupt_change_frame_reaches_the_subscriber_as_a_decode_error() {
	// A change frame that fails to decode must surface its error, never pass as an empty change.
	let (changes, decode_error) = changes_from_rbcf(&corrupt_rbcf());

	assert!(decode_error.is_some(), "a failed decode must carry its error");
	assert!(changes.is_empty());
}

#[test]
fn valid_change_frame_decodes_to_its_changes_with_no_error() {
	// A clean change frame must keep its rows and op, otherwise the error path swallowed a good change.
	let (changes, decode_error) = changes_from_rbcf(&rbcf(&[update_frame(7)]));

	assert_eq!(decode_error, None);
	assert_eq!(changes.len(), 1);
	assert_eq!(changes[0].kind, ChangeKind::Update);
	let id = frame_column(&changes[0].frame, "id").expect("the id column reads").expect("the id column decodes");
	assert_eq!(id.get_value(0), Value::Int32(7));
}

#[test]
fn corrupt_query_response_completes_the_request_with_a_decode_error() {
	// A response that fails to decode must fail the waiting request, never leave it waiting forever.
	let response = match query_response_from_rbcf("req-1".to_string(), &corrupt_rbcf(), None) {
		ClientResponse::Json(response) => response,
		ClientResponse::Frames(..) => panic!("a failed decode must not complete as frames"),
	};

	assert_eq!(response.id, "req-1");
	match parse_query_response(*response) {
		Err(error) => assert_eq!(error.0.code, "DECODE"),
		Ok(_) => panic!("a failed decode must reach the caller as an error"),
	}
}

#[test]
fn valid_query_response_completes_the_request_with_its_frames() {
	// A clean response must complete as frames, otherwise every binary query would fail.
	let expected = vec![update_frame(7)];

	match query_response_from_rbcf("req-1".to_string(), &rbcf(&expected), None) {
		ClientResponse::Frames(frames, _) => assert_eq!(frames, expected),
		ClientResponse::Json(_) => panic!("a clean decode must complete as frames"),
	}
}

use reifydb_codec::json::to::convert_frames;
use serde_json::{Value as JsonValue, json};

use crate::{WireChangeEntry, WireChangePayload, ws::client::wire::change_entries_from_json};

fn malformed_body() -> JsonValue {
	json!({ "frames": [{ "columns": "not a column list" }] })
}

fn valid_body() -> JsonValue {
	let frame = frame_from_batch(batch(vec![factory::int32("id", [7])]).expect("an int32 column forms a batch"))
		.with_op(DiffType::Update);
	json!({ "frames": convert_frames(&[frame]).expect("the frame converts") })
}

fn entry(subscription_id: &str, body: JsonValue) -> WireChangeEntry {
	WireChangeEntry {
		subscription_id: subscription_id.to_string(),
		content_type: "application/vnd.reifydb.frames".to_string(),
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

fn frame_from_batch(batch: RecordBatch) -> Frame {
	let (layout, rows) = split_batch(&batch).unwrap();
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
