// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	error::diagnostic::ephemeral_subscription::ephemeral_subscription_lagged,
	interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_server::format::WireFormat;
use reifydb_sub_server_ws::{
	ephemeral_subscription::registry::{EphemeralSubscriptionRegistry, PushMessage, WsWireSink},
	response::ServerPush,
};
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_transaction_api::staged::StagedBatch;
use reifydb_value::value::{
	Value,
	change_op::ChangeOp,
	duration::Duration,
	uuid::Uuid7,
	value_type::{ValueType, field::FieldType},
};
use serde_json::{Value as JsonValue, from_str, json};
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

fn int64_row(name: &str, value: i64) -> (RowLayout, Vec<Row>) {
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
	(layout, vec![Row::new(Default::default(), vec![Value::Int64(value)].into())])
}

#[test]
fn a_lagged_ephemeral_subscription_is_closed_with_its_diagnostic_and_no_pending_rows() {
	// Without the diagnostic a lagged browser reports a generic close and never learns it must resubscribe.
	let (push_tx, mut push_rx) = unbounded_channel();
	let clock = Clock::Mock(MockClock::from_millis(1000));
	let registry = EphemeralSubscriptionRegistry::new(clock.clone());
	let id = EphemeralSubscriptionId(7);
	registry.ephemeral_subscribe(
		id,
		Uuid7::generate(&clock, &Rng::seeded(1)),
		WsWireSink::new(push_tx),
		WireFormat::Json,
		false,
		Duration::zero(),
		Duration::zero(),
	);
	deliver(&registry, &id, ChangeOp::Insert, int64_row("v", 1));
	let diagnostic = ephemeral_subscription_lagged(7, 1024, 3);

	registry.terminate(&id, diagnostic.clone());

	let (ephemeral_subscription_id, reason) = match push_rx.try_recv() {
		Ok(PushMessage::EphemeralSubscriptionClosed {
			ephemeral_subscription_id,
			reason,
		}) => (ephemeral_subscription_id, reason),
		other => panic!("a lagged subscription must be closed before anything else, got {other:?}"),
	};
	assert_eq!(ephemeral_subscription_id, id);
	assert_eq!(reason.as_ref(), Some(&diagnostic), "the close must carry the lag diagnostic unchanged");
	assert!(push_rx.try_recv().is_err(), "the missed rows are gone, so nothing may follow the close");
	assert!(registry.active_ephemeral_subscriptions().is_empty(), "the closed subscription must be forgotten");

	let wire: JsonValue = from_str(
		&ServerPush::ephemeral_subscription_closed(ephemeral_subscription_id.to_string(), reason).to_json(),
	)
	.unwrap();
	assert_eq!(wire["payload"]["reason"]["value"]["code"], json!("ESUBS_005"));
	assert_eq!(wire["payload"]["reason"]["value"]["help"], json!(diagnostic.help));
}
