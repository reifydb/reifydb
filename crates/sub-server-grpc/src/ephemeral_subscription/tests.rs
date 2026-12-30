// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::{ResultSet, rows::Rows},
	row::{layout::RowLayout, view::Row},
};
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_core::registry::PromoteResult;
use reifydb_subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery};
use reifydb_transaction_api::staged::StagedBatch;
use reifydb_value::value::{
	Value,
	change_op::ChangeOp,
	duration::Duration,
	uuid::Uuid7,
	value_type::{ValueType, field::FieldType},
};
use serde_json::from_str;

use super::*;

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

type Events = mpsc::UnboundedReceiver<Result<EphemeralSubscriptionEvent, Status>>;

fn single_int_columns(name: &str, value: i64) -> (RowLayout, Vec<Row>) {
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

fn registry_with_sink() -> (EphemeralSubscriptionRegistry, Uuid7, GrpcWireSink, Events) {
	let clock = Clock::Mock(MockClock::from_millis(1000));
	let rng = Rng::seeded(42);
	let registry: EphemeralSubscriptionRegistry = EphemeralSubscriptionRegistry::new(clock.clone());
	let connection_id = Uuid7::generate(&clock, &rng);
	let (tx, rx) = mpsc::unbounded_channel();
	(registry, connection_id, GrpcWireSink::new(tx), rx)
}

fn next_event(rx: &mut Events) -> ephemeral_subscription_event::Event {
	rx.try_recv().expect("an event").expect("ok").event.expect("a filled event")
}

#[tokio::test]
async fn one_flush_coalesces_two_ephemeral_subscriptions_into_one_change_event() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();

	let sub_a = EphemeralSubscriptionId(1);
	let sub_b = EphemeralSubscriptionId(2);
	for sub in [sub_a, sub_b] {
		registry.ephemeral_subscribe(
			sub,
			connection_id,
			sink.clone(),
			WireFormat::Rbcf,
			false,
			Duration::zero(),
			Duration::zero(),
		);
	}

	assert!(matches!(
		deliver(&registry, &sub_a, ChangeOp::Insert, single_int_columns("v", 1)),
		DeliveryResult::Delivered
	));
	assert!(matches!(
		deliver(&registry, &sub_b, ChangeOp::Insert, single_int_columns("v", 2)),
		DeliveryResult::Delivered
	));

	assert!(rx.try_recv().is_err());

	registry.flush();

	let event = next_event(&mut rx);
	assert!(rx.try_recv().is_err());
	match event {
		ephemeral_subscription_event::Event::Change(c) => {
			let mut ids: Vec<String> =
				c.entries.iter().map(|e| e.ephemeral_subscription_id.clone()).collect();
			ids.sort();
			assert_eq!(ids, vec![sub_a.to_string(), sub_b.to_string()]);
		}
		other => panic!("expected Change, got {:?}", other),
	}
}

#[tokio::test]
async fn test_push_result_sets_for_remote_ephemeral_subscription() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();
	let sub_remote = EphemeralSubscriptionId(42);
	registry.ephemeral_subscribe_remote(sub_remote, connection_id, sink, WireFormat::Rbcf);

	let result_sets = vec![result_set_from_rows(single_int_columns("v", 99)).with_op(ChangeOp::Insert)];
	assert!(registry.push_result_sets(sub_remote, result_sets));

	registry.flush();
	match next_event(&mut rx) {
		ephemeral_subscription_event::Event::Change(c) => {
			assert_eq!(c.entries.len(), 1);
			assert_eq!(c.entries[0].ephemeral_subscription_id, sub_remote.to_string());
		}
		other => panic!("expected Change, got {:?}", other),
	}
}

#[tokio::test]
async fn closing_a_remote_ephemeral_subscription_sends_its_pending_change_then_the_close() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();
	let sub = EphemeralSubscriptionId(123);
	registry.ephemeral_subscribe_remote(sub, connection_id, sink, WireFormat::Rbcf);
	assert!(registry.push_result_sets(
		sub,
		vec![result_set_from_rows(single_int_columns("v", 1)).with_op(ChangeOp::Insert)]
	));

	assert!(registry.close(sub));

	match next_event(&mut rx) {
		ephemeral_subscription_event::Event::Change(c) => {
			assert_eq!(c.entries.len(), 1);
			assert_eq!(c.entries[0].ephemeral_subscription_id, sub.to_string());
		}
		other => panic!("expected the pending Change first, got {:?}", other),
	}
	match next_event(&mut rx) {
		ephemeral_subscription_event::Event::EphemeralSubscriptionClosed(m) => {
			assert_eq!(m.ephemeral_subscription_id, sub.to_string())
		}
		other => panic!("expected EphemeralSubscriptionClosed, got {:?}", other),
	}
	assert!(rx.try_recv().is_err(), "nothing may follow the close");
}

#[tokio::test]
async fn a_terminated_ephemeral_subscription_is_closed_with_its_reason() {
	// Leaving the reason out makes a failed query look like an ordinary end to every grpc client.
	let (registry, connection_id, sink, mut rx) = registry_with_sink();
	let sub = EphemeralSubscriptionId(9);
	registry.ephemeral_subscribe_remote(sub, connection_id, sink, WireFormat::Rbcf);

	registry.terminate(
		&sub,
		Diagnostic {
			code: "NUMBER_007".to_string(),
			..Default::default()
		},
	);

	let ephemeral_subscription_event::Event::EphemeralSubscriptionClosed(closed) = next_event(&mut rx) else {
		panic!("a terminated subscription must be closed");
	};
	let reason: WithSources<Diagnostic> = from_str(&closed.reason.expect("the reason must be sent")).unwrap();
	assert_eq!(reason.value.code, "NUMBER_007");
}

#[tokio::test]
async fn test_warming_buffers_until_promote() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();

	let sub = EphemeralSubscriptionId(7001);
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink,
		WireFormat::Rbcf,
		true,
		Duration::zero(),
		Duration::zero(),
	);

	assert!(matches!(
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 1)),
		DeliveryResult::Delivered
	));
	assert!(matches!(
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 2)),
		DeliveryResult::Delivered
	));
	registry.flush();
	assert!(rx.try_recv().is_err(), "no pushes while warming");

	match registry.promote_to_live(sub) {
		PromoteResult::Promoted(n) => assert_eq!(n, 2),
		other => panic!("unexpected promote result: {:?}", other),
	}
	assert!(rx.try_recv().is_err(), "promote queues the buffered changes for the next flush");

	registry.flush();
	match next_event(&mut rx) {
		ephemeral_subscription_event::Event::Change(c) => {
			assert_eq!(c.entries.len(), 1, "both buffered changes travel in the one entry");
			assert_eq!(c.entries[0].ephemeral_subscription_id, sub.to_string());
		}
		other => panic!("expected Change, got {:?}", other),
	}
	assert!(rx.try_recv().is_err());

	assert!(matches!(
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", 3)),
		DeliveryResult::Delivered
	));
	registry.flush();
	assert!(matches!(next_event(&mut rx), ephemeral_subscription_event::Event::Change(_)));
}

#[tokio::test]
async fn test_warming_overflow_marks_ephemeral_subscription() {
	let (registry, connection_id, sink, _rx) = registry_with_sink();

	let sub = EphemeralSubscriptionId(7002);
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink,
		WireFormat::Rbcf,
		true,
		Duration::zero(),
		Duration::zero(),
	);

	for v in 0..1_025 {
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", v));
	}

	match registry.promote_to_live(sub) {
		PromoteResult::Overflowed => {}
		other => panic!("expected Overflowed, got {:?}", other),
	}
}

#[tokio::test]
async fn test_warming_at_the_limit_keeps_every_change() {
	// A limit reached too early would end a healthy subscription while it still gets its start rows.
	let (registry, connection_id, sink, _rx) = registry_with_sink();

	let sub = EphemeralSubscriptionId(7002);
	registry.ephemeral_subscribe(
		sub,
		connection_id,
		sink,
		WireFormat::Rbcf,
		true,
		Duration::zero(),
		Duration::zero(),
	);

	for v in 0..1_024 {
		deliver(&registry, &sub, ChangeOp::Insert, single_int_columns("v", v));
	}

	match registry.promote_to_live(sub) {
		PromoteResult::Promoted(1_024) => {}
		other => panic!("expected Promoted(1024), got {:?}", other),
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
