// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::sync::Arc;

use reifydb_codec::{
	result_set::{ResultSet, encode::encode_result_sets, options::EncodeOptions, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_core::wire_sink::{ChangeDelivery, WireSink};
use reifydb_sub_server_grpc::{
	ephemeral_subscription::{EphemeralSubscriptionRegistry, GrpcWireSink, WireFormat},
	generated::ephemeral_subscription_event::Event,
};
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_transaction_api::staged::StagedBatch;
use reifydb_value::value::{
	Value,
	change_op::ChangeOp,
	digest::Digest,
	duration::Duration,
	uuid::Uuid7,
	value_type::{ValueType, field::FieldType, scalar::ScalarType},
};
use tokio::sync::mpsc::unbounded_channel;

fn deliver(
	registry: &impl EphemeralSubscriptionDelivery,
	id: &EphemeralSubscriptionId,
	op: ChangeOp,
	columns: (RowLayout, Vec<Row>),
) -> DeliveryResult {
	let (layout, rows) = columns;
	registry.try_deliver(
		id,
		vec![StagedBatch {
			op,
			layout: Arc::new(layout),
			rows,
			numbers: None,
			lease: None,
		}],
	)
}

fn unencodable_digest() -> (RowLayout, Vec<Row>) {
	// The Utf8 inner is what rbcf refuses, so the one row must be a real digest, not a none.
	let digest_type = ValueType::digest(ScalarType::Utf8, 10_000);
	let layout = RowLayout::overlay([("a".to_string(), FieldType::from(digest_type))]).unwrap();
	let digest = Value::Digest(Box::new(Digest::new(ScalarType::Float64, 10_000).unwrap()));
	(layout, vec![Row::new(Default::default(), vec![digest].into())])
}

#[test]
fn a_change_that_fails_to_rbcf_encode_reaches_the_subscriber_as_a_close_not_an_empty_change() {
	// Empty rbcf bytes read as an empty change on the client, so an encode failure must close the subscription
	// instead.
	let columns = unencodable_digest();
	assert!(
		encode_result_sets(
			&[result_set_from_rows(columns.clone()).with_op(ChangeOp::Insert)],
			&EncodeOptions::fast()
		)
		.is_err(),
		"the change must be unencodable for this test to mean anything"
	);
	let (tx, mut rx) = unbounded_channel();
	let sink = GrpcWireSink::new(tx);
	assert_eq!(
		sink.send_change(
			WireFormat::Rbcf,
			vec![(
				EphemeralSubscriptionId(1),
				vec![vec![StagedBatch::from_result_set(
					result_set_from_rows(columns.clone()).with_op(ChangeOp::Insert)
				)
				.unwrap()]]
			)]
		),
		ChangeDelivery::Delivered {
			failed: vec![EphemeralSubscriptionId(1)]
		},
		"the sink must name the entry it could not encode"
	);
	assert!(rx.try_recv().is_err(), "the unencodable entry must not reach the stream as a change");

	let clock = Clock::Mock(MockClock::from_millis(1000));
	let registry = EphemeralSubscriptionRegistry::new(clock.clone());
	registry.ephemeral_subscribe(
		EphemeralSubscriptionId(1),
		Uuid7::generate(&clock, &Rng::seeded(1)),
		sink,
		WireFormat::Rbcf,
		false,
		Duration::zero(),
		Duration::zero(),
	);
	deliver(&registry, &EphemeralSubscriptionId(1), ChangeOp::Insert, columns);
	registry.flush();

	let pushed = rx.try_recv();
	match pushed {
		Ok(Ok(event)) => match event.event {
			Some(Event::EphemeralSubscriptionClosed(closed)) => {
				assert_eq!(closed.ephemeral_subscription_id, "1")
			}
			other => panic!("expected the subscription to close, got {other:?}"),
		},
		other => panic!("expected a close event on the stream, got {other:?}"),
	}
	assert!(rx.try_recv().is_err(), "nothing may follow the close");
}

fn result_set_from_rows(columns: (RowLayout, Vec<Row>)) -> ResultSet {
	let (layout, rows) = columns;
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(rows),
		op: None,
	}
}
