// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, iter::from_fn, sync::Arc};

use reifydb_codec::{
	result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions, rows::Rows},
	row::layout::rows_layout,
};
use reifydb_testing_core::rows::{layout_of, rows_of};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::sources::WithSources,
	value::{
		Value,
		change_op::ChangeOp,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};
use serde_json::to_string;
use tokio::sync::mpsc::unbounded_channel;

use super::{RawChangePayload, Route, change_from_rbcf};
use crate::{
	ChangeKind,
	grpc::{
		client::stream::{close_route, route_change_event},
		generated::{ChangeEntry, ChangeEvent, EphemeralSubscriptionClosedEvent},
	},
};

fn update_result_set(id: i32) -> ResultSet {
	int32_result_set("id", id).with_op(ChangeOp::Update)
}

fn rbcf(result_sets: &[ResultSet]) -> Vec<u8> {
	encode_result_sets(result_sets, &EncodeOptions::default()).unwrap()
}

#[test]
fn corrupt_rbcf_reaches_the_subscriber_as_a_decode_error() {
	// A payload that fails to decode must surface its error, never pass as an empty change.
	let mut bytes = rbcf(&[update_result_set(7)]);
	bytes.truncate(bytes.len() / 2);

	let change = change_from_rbcf(&bytes);

	assert!(change.decode_error.is_some(), "a failed decode must carry its error");
	assert!(change.changes.is_empty());
}

#[test]
fn valid_rbcf_decodes_to_its_changes_with_no_error() {
	// A clean payload must keep its rows and op, otherwise the error path swallowed a good change.
	let change = change_from_rbcf(&rbcf(&[update_result_set(7)]));

	assert_eq!(change.decode_error, None);
	assert_eq!(change.changes.len(), 1);
	assert_eq!(change.changes[0].kind, ChangeKind::Update);
	let id = result_set_column(&change.changes[0].result_set, "id")
		.expect("the id column reads")
		.expect("the id column decodes");
	assert_eq!(id[0].clone(), Value::Int32(7));
}

#[test]
fn a_change_event_splits_into_one_payload_per_listed_ephemeral_subscription() {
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
	let bytes = rbcf(&[update_result_set(7)]);

	route_change_event(
		ChangeEvent {
			entries: vec![
				ChangeEntry {
					ephemeral_subscription_id: "1".to_string(),
					rbcf: bytes.clone(),
				},
				ChangeEntry {
					ephemeral_subscription_id: "2".to_string(),
					rbcf: Vec::new(),
				},
				ChangeEntry {
					ephemeral_subscription_id: "3".to_string(),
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

fn close_with(reason: Option<String>) -> Vec<Option<String>> {
	// The change is queued first, so a close that overtakes or drops it shows as a missing leading none.
	let (sender, mut receiver) = unbounded_channel();
	let mut routes = HashMap::from([(
		"1".to_string(),
		Route {
			handle_id: "1".to_string(),
			sender,
		},
	)]);
	route_change_event(
		ChangeEvent {
			entries: vec![ChangeEntry {
				ephemeral_subscription_id: "1".to_string(),
				rbcf: Vec::new(),
			}],
		},
		&mut routes,
	);
	close_route(
		EphemeralSubscriptionClosedEvent {
			ephemeral_subscription_id: "1".to_string(),
			reason,
		},
		&mut routes,
	);
	assert!(routes.is_empty(), "a closed subscription must leave no route behind");
	from_fn(|| receiver.try_recv().ok()).map(|item| item.err().map(|error| error.0.code)).collect()
}

#[test]
fn a_close_hands_over_its_reason_after_the_changes_before_it() {
	let reason = to_string(&WithSources {
		value: Diagnostic {
			code: "NUMBER_007".to_string(),
			..Default::default()
		},
	})
	.unwrap();
	assert_eq!(close_with(Some(reason)), [None, Some("NUMBER_007".to_string())]);
}

#[test]
fn a_close_without_a_reason_only_ends_the_handle() {
	assert_eq!(close_with(None), [None]);
}

#[test]
fn an_undecodable_close_reason_is_reported_and_never_dropped() {
	// Dropping it would hide that the server closed the subscription on an error.
	let received = close_with(Some("not json".to_string()));
	assert_eq!(received.len(), 2);
	assert!(received[1].is_some(), "a reason that does not decode must still end the handle with an error");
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
