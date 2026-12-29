// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions, rows::Rows},
	row::{layout::RowLayout, view::Row},
	wire::RawChangePayload,
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_server::format::WireFormat;
use reifydb_sub_server_ws::ephemeral_subscription::registry::{EphemeralSubscriptionRegistry, WsWireSink};
use reifydb_subscription::delivery::EphemeralSubscriptionDelivery;
use reifydb_value::value::{
	Value,
	change_op::ChangeOp,
	uuid::Uuid7,
	value_type::{ValueType, field::FieldType},
};
use tokio::sync::mpsc::unbounded_channel;

fn change(column: (RowLayout, Vec<Row>)) -> Vec<ResultSet> {
	let result_set = result_set_from_rows(column);
	vec![result_set.with_op(ChangeOp::Insert)]
}

fn int32() -> (RowLayout, Vec<Row>) {
	let layout = RowLayout::overlay([(
		"a".to_string(),
		FieldType {
			value_type: ValueType::Int32,
			optional: false,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: false,
		},
	)])
	.unwrap();
	(layout, vec![Row::new(Default::default(), vec![Value::Int32(7)].into())])
}

#[test]
fn a_remote_change_that_fails_to_decode_is_not_delivered_as_an_empty_change() {
	// An empty change is a valid delivery, so a payload the server cannot decode must never look like one.
	let mut corrupt = encode_result_sets(&change(int32()), &EncodeOptions::fast()).unwrap();
	corrupt.truncate(corrupt.len() / 2);

	for format in [WireFormat::Json, WireFormat::Results, WireFormat::Rbcf] {
		let clock = Clock::Mock(MockClock::from_millis(1000));
		let registry = EphemeralSubscriptionRegistry::new(clock.clone());
		let (push_tx, mut push_rx) = unbounded_channel();
		registry.ephemeral_subscribe_remote(
			EphemeralSubscriptionId(1),
			Uuid7::generate(&clock, &Rng::seeded(1)),
			WsWireSink::new(push_tx),
			format,
		);

		let pushed = registry.push_payload(EphemeralSubscriptionId(1), RawChangePayload::Rbcf(corrupt.clone()));
		registry.flush();

		assert!(!pushed, "{format:?}: a corrupt change was accepted");
		assert!(push_rx.try_recv().is_err(), "{format:?}: a corrupt change reached the socket");
	}
}

fn result_set_from_rows(columns: (RowLayout, Vec<Row>)) -> ResultSet {
	let (layout, rows) = columns;
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}
