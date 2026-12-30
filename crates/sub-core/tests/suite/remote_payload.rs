// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::{
		ResultSet, decode::decode_result_sets, encode::encode_result_sets, options::EncodeOptions, rows::Rows,
	},
	row::{layout::RowLayout, view::Row},
	wire::{RawChangePayload, WireFormat as ClientWireFormat},
};
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_core::{
	registry::EphemeralSubscriptionRegistry,
	wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink},
};
use reifydb_subscription::delivery::DeliveryResult;
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::{
	error::Diagnostic,
	value::{
		Value,
		change_op::ChangeOp,
		uuid::Uuid7,
		value_type::{ValueType, field::FieldType},
	},
};

#[derive(Clone)]
struct OpenSink;

impl WireSink for OpenSink {
	type Format = ();

	fn client_wire_format(_format: ()) -> ClientWireFormat {
		ClientWireFormat::Rbcf
	}

	fn send_ephemeral_subscribed(&self, _ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		DeliveryResult::Delivered
	}

	fn send_change(
		&self,
		_format: (),
		_entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery {
		ChangeDelivery::Delivered {
			failed: Vec::new(),
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		_ephemeral_subscription_id: EphemeralSubscriptionId,
		_reason: Option<Diagnostic>,
	) -> DeliveryResult {
		DeliveryResult::Delivered
	}
}

fn encoded_change() -> Vec<u8> {
	let result_sets = vec![int64_result_set("v", 99).with_op(ChangeOp::Insert)];
	encode_result_sets(&result_sets, &EncodeOptions::fast()).unwrap()
}

#[test]
fn a_remote_change_that_fails_to_decode_stops_the_proxy() {
	// Queued as an empty change, undecodable bytes would keep the proxy alive and the subscriber never told.
	let clock = Clock::Mock(MockClock::from_millis(1000));
	let rng = Rng::seeded(42);
	let registry = EphemeralSubscriptionRegistry::new(clock.clone());
	let ephemeral_subscription_id = EphemeralSubscriptionId(42);
	registry.ephemeral_subscribe_remote(ephemeral_subscription_id, Uuid7::generate(&clock, &rng), OpenSink, ());
	let bytes = encoded_change();
	let mut corrupt = bytes.clone();
	corrupt.truncate(corrupt.len() / 2);
	assert!(
		decode_result_sets(&corrupt).is_err(),
		"the truncated payload must be undecodable for this test to mean anything"
	);
	assert!(
		registry.push_payload(ephemeral_subscription_id, RawChangePayload::Rbcf(bytes)),
		"a decodable change must reach the subscription for this test to mean anything"
	);

	let pushed = registry.push_payload(ephemeral_subscription_id, RawChangePayload::Rbcf(corrupt));

	assert!(!pushed, "an undecodable remote change was accepted as a delivery");
}

#[test]
fn a_remote_change_for_an_ephemeral_unsubscribed_subscription_is_refused() {
	// Without the unknown-id check a released subscription keeps delivering and its proxy never stops.
	let clock = Clock::Mock(MockClock::from_millis(1000));
	let rng = Rng::seeded(42);
	let registry = EphemeralSubscriptionRegistry::new(clock.clone());
	let connection_id = Uuid7::generate(&clock, &rng);
	let kept = EphemeralSubscriptionId(1);
	let released = EphemeralSubscriptionId(2);
	registry.ephemeral_subscribe_remote(kept, connection_id, OpenSink, ());
	registry.ephemeral_subscribe_remote(released, connection_id, OpenSink, ());
	assert!(
		registry.push_payload(released, RawChangePayload::Rbcf(encoded_change())),
		"a change must reach the subscription while it is still registered for this test to mean anything"
	);
	assert!(
		registry.ephemeral_unsubscribe(released),
		"the subscription must be registered before it can be released"
	);

	let pushed = registry.push_payload(released, RawChangePayload::Rbcf(encoded_change()));

	assert!(!pushed, "a remote change for a released subscription was accepted, so its proxy keeps running");
	assert!(
		registry.push_payload(kept, RawChangePayload::Rbcf(encoded_change())),
		"releasing one subscription must not stop the ones that are still subscribed"
	);
}

fn int64_result_set(name: &str, value: i64) -> ResultSet {
	let layout = RowLayout::overlay([(
		name.to_string(),
		FieldType {
			value_type: ValueType::Int64,
			optional: false,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: false,
		},
	)])
	.unwrap();
	ResultSet {
		layout: Arc::new(layout),
		rows: Rows::new(vec![Row::new(Default::default(), vec![Value::Int64(value)].into())]),
		op: None,
	}
}
