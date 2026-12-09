// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use reifydb_routine_abi::value_call::split_batch;
use std::sync::Arc;
use arrow_array::RecordBatch;
use std::collections::HashMap;

use reifydb_codec::frame::Frame;
use reifydb_codec::frame::{encode::encode_frames, options::EncodeOptions};
use reifydb_core::value::{batch::batch, column::factory};
use reifydb_value::value::{Value, diff_type::DiffType};
use tokio::sync::mpsc::unbounded_channel;

use super::{RawChangePayload, Route, change_from_rbcf};
use crate::{
	ChangeKind,
	grpc::{
		client::stream::route_change_event,
		generated::{ChangeEntry, ChangeEvent},
	},
};

fn update_frame(id: i32) -> Frame {
	frame_from_batch(batch(vec![factory::int32("id", [id])]).expect("an int32 column forms a batch"))
		.with_op(DiffType::Update)
}

fn rbcf(frames: &[Frame]) -> Vec<u8> {
	encode_frames(frames, &EncodeOptions::default()).unwrap()
}

#[test]
fn corrupt_rbcf_reaches_the_subscriber_as_a_decode_error() {
	// A payload that fails to decode must surface its error, never pass as an empty change.
	let mut bytes = rbcf(&[update_frame(7)]);
	bytes.truncate(bytes.len() / 2);

	let change = change_from_rbcf(&bytes);

	assert!(change.decode_error.is_some(), "a failed decode must carry its error");
	assert!(change.changes.is_empty());
}

#[test]
fn valid_rbcf_decodes_to_its_changes_with_no_error() {
	// A clean payload must keep its rows and op, otherwise the error path swallowed a good change.
	let change = change_from_rbcf(&rbcf(&[update_frame(7)]));

	assert_eq!(change.decode_error, None);
	assert_eq!(change.changes.len(), 1);
	assert_eq!(change.changes[0].kind, ChangeKind::Update);
	let id = frame_column(&change.changes[0].frame, "id").expect("the id column reads").expect("the id column decodes");
	assert_eq!(id.get_value(0), Value::Int32(7));
}

#[test]
fn a_change_event_splits_into_one_payload_per_listed_subscription() {
	// Sending every entry to every handle, or dropping the empty one, hands a subscription another's rows.
	let (first_tx, mut first_rx) = unbounded_channel();
	let (second_tx, mut second_rx) = unbounded_channel();
	let mut routes = HashMap::from([
		(
			"1".to_string(),
			Route {
				handle_id: "1".to_string(),
				sender: first_tx,
			},
		),
		(
			"2".to_string(),
			Route {
				handle_id: "2".to_string(),
				sender: second_tx,
			},
		),
	]);
	let bytes = rbcf(&[update_frame(7)]);

	route_change_event(
		ChangeEvent {
			entries: vec![
				ChangeEntry {
					subscription_id: "1".to_string(),
					rbcf: bytes.clone(),
				},
				ChangeEntry {
					subscription_id: "2".to_string(),
					rbcf: Vec::new(),
				},
				ChangeEntry {
					subscription_id: "3".to_string(),
					rbcf: bytes.clone(),
				},
			],
		},
		&mut routes,
	);

	assert!(matches!(first_rx.try_recv(), Ok(Ok(RawChangePayload::Rbcf(b))) if b == bytes));
	assert!(first_rx.try_recv().is_err(), "handle 1 must receive only its own entry");
	assert!(matches!(second_rx.try_recv(), Ok(Ok(RawChangePayload::Empty))));
	assert!(second_rx.try_recv().is_err(), "handle 2 must receive only its own entry");
	assert_eq!(routes.len(), 2, "an entry for an unknown id must not create or drop a route");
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
