// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::{Frame, encode::encode_frames, options::EncodeOptions},
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_core::wire_sink::{ChangeDelivery, WireSink};
use reifydb_sub_server::format::WireFormat;
use reifydb_sub_server_ws::ephemeral_subscription::registry::{EphemeralSubscriptionRegistry, PushMessage, WsWireSink};
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_value::value::{
	Value,
	diff_type::DiffType,
	digest::Digest,
	duration::Duration,
	uuid::Uuid7,
	value_type::{ValueType, field::FieldType},
};
use tokio::sync::mpsc::unbounded_channel;

fn deliver(
	registry: &impl EphemeralSubscriptionDelivery,
	id: &EphemeralSubscriptionId,
	op: DiffType,
	columns: (RowLayout, Vec<Row>),
) -> DeliveryResult {
	let (layout, rows) = columns;
	registry.try_deliver(id, op, Arc::new(layout), rows)
}

fn unencodable_digest() -> (RowLayout, Vec<Row>) {
	// The Utf8 inner is what rbcf refuses, so the one row must be a real digest, not a none.
	let digest_type = ValueType::Digest {
		inner: Box::new(ValueType::Utf8),
		accuracy: 10_000,
	};
	let layout = RowLayout::overlay([("a".to_string(), FieldType::from(digest_type))]).unwrap();
	let digest = Value::Digest(Box::new(Digest::new(ValueType::Float64, 10_000).unwrap()));
	(layout, vec![Row::new(Default::default(), vec![digest].into())])
}

#[test]
fn a_change_that_fails_to_rbcf_encode_is_announced_to_the_subscriber() {
	// A subscription dropped without a notice leaves its client waiting forever for changes.
	let columns = unencodable_digest();
	assert!(
		encode_frames(&[frame_from_rows(columns.clone()).with_op(DiffType::Insert)], &EncodeOptions::fast())
			.is_err(),
		"the change must be unencodable for this test to mean anything"
	);
	let (push_tx, mut push_rx) = unbounded_channel();
	let sink = WsWireSink::new(push_tx);
	assert_eq!(
		sink.send_change(
			WireFormat::Rbcf,
			vec![(
				EphemeralSubscriptionId(1),
				vec![frame_from_rows(columns.clone()).with_op(DiffType::Insert)]
			)]
		),
		ChangeDelivery::Delivered {
			failed: vec![EphemeralSubscriptionId(1)]
		},
		"the sink must name the entry it could not encode"
	);
	assert!(push_rx.try_recv().is_err(), "the unencodable entry must not reach the socket");

	let clock = Clock::Mock(MockClock::from_millis(1000));
	let registry = EphemeralSubscriptionRegistry::new(clock.clone());
	registry.ephemeral_subscribe(
		EphemeralSubscriptionId(1),
		Uuid7::generate(&clock, &Rng::seeded(1)),
		sink,
		WireFormat::Rbcf,
		None,
		Duration::zero(),
		Duration::zero(),
	);
	deliver(&registry, &EphemeralSubscriptionId(1), DiffType::Insert, columns);
	registry.flush();

	match push_rx.try_recv() {
		Ok(PushMessage::EphemeralSubscriptionClosed {
			ephemeral_subscription_id,
			..
		}) => assert_eq!(ephemeral_subscription_id, EphemeralSubscriptionId(1)),
		other => panic!("the subscriber must be told its subscription closed, got {other:?}"),
	}
	assert!(push_rx.try_recv().is_err(), "nothing may follow the close notice");
	assert!(registry.active_ephemeral_subscriptions().is_empty(), "the closed subscription must be forgotten");
}

fn frame_from_rows(columns: (RowLayout, Vec<Row>)) -> Frame {
	let (layout, rows) = columns;
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}
