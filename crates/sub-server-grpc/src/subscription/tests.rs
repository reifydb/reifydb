// SPDX-License-Identifier: Apache-2.0

use reifydb_codec::frame::Frame;
use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_core::value::batch::single_row;
use reifydb_routine_abi::value_call::split_batch;
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	rng::Rng,
};
use reifydb_sub_core::registry::PromoteResult;
use reifydb_subscription::delivery::{DeliveryResult, SubscriptionDelivery};
use reifydb_value::value::{Value, diff_type::DiffType, duration::Duration, uuid::Uuid7};

use super::*;

fn deliver(registry: &impl SubscriptionDelivery, id: &SubscriptionId, op: DiffType, columns: RecordBatch) -> DeliveryResult {
	let (layout, rows) = split_batch(&columns).unwrap();
	registry.try_deliver(id, op, Arc::new(layout), rows)
}

type Events = mpsc::UnboundedReceiver<Result<SubscriptionEvent, Status>>;

fn single_int_columns(name: &str, value: i64) -> RecordBatch {
	single_row([(name, Value::Int64(value))]).unwrap()
}

fn registry_with_sink() -> (SubscriptionRegistry, Uuid7, GrpcWireSink, Events) {
	let clock = Clock::Mock(MockClock::from_millis(1000));
	let rng = Rng::seeded(42);
	let registry: SubscriptionRegistry = SubscriptionRegistry::new(clock.clone());
	let connection_id = Uuid7::generate(&clock, &rng);
	let (tx, rx) = mpsc::unbounded_channel();
	(registry, connection_id, GrpcWireSink::new(tx), rx)
}

fn next_event(rx: &mut Events) -> subscription_event::Event {
	rx.try_recv().expect("an event").expect("ok").event.expect("a filled event")
}

#[tokio::test]
async fn one_flush_coalesces_two_subscriptions_into_one_change_event() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();

	let sub_a = SubscriptionId(1);
	let sub_b = SubscriptionId(2);
	for sub in [sub_a, sub_b] {
		registry.subscribe(
			sub,
			connection_id,
			sink.clone(),
			WireFormat::Rbcf,
			None,
			Duration::zero(),
			Duration::zero(),
		);
	}

	assert!(matches!(
		deliver(&registry, &sub_a, DiffType::Insert, single_int_columns("v", 1)),
		DeliveryResult::Delivered
	));
	assert!(matches!(
		deliver(&registry, &sub_b, DiffType::Insert, single_int_columns("v", 2)),
		DeliveryResult::Delivered
	));

	assert!(rx.try_recv().is_err());

	registry.flush();

	let event = next_event(&mut rx);
	assert!(rx.try_recv().is_err());
	match event {
		subscription_event::Event::Change(c) => {
			let mut ids: Vec<String> = c.entries.iter().map(|e| e.subscription_id.clone()).collect();
			ids.sort();
			assert_eq!(ids, vec![sub_a.to_string(), sub_b.to_string()]);
		}
		other => panic!("expected Change, got {:?}", other),
	}
}

#[tokio::test]
async fn test_push_frames_for_remote_subscription() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();
	let sub_remote = SubscriptionId(42);
	registry.subscribe_remote(sub_remote, connection_id, sink, WireFormat::Rbcf);

	let frames = vec![frame_from_batch(single_int_columns("v", 99))];
	assert!(registry.push_frames(sub_remote, frames));

	registry.flush();
	match next_event(&mut rx) {
		subscription_event::Event::Change(c) => {
			assert_eq!(c.entries.len(), 1);
			assert_eq!(c.entries[0].subscription_id, sub_remote.to_string());
		}
		other => panic!("expected Change, got {:?}", other),
	}
}

#[tokio::test]
async fn closing_a_remote_subscription_sends_its_pending_change_then_the_close() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();
	let sub = SubscriptionId(123);
	registry.subscribe_remote(sub, connection_id, sink, WireFormat::Rbcf);
	assert!(registry.push_frames(sub, vec![frame_from_batch(single_int_columns("v", 1))]));

	assert!(registry.close(sub));

	match next_event(&mut rx) {
		subscription_event::Event::Change(c) => {
			assert_eq!(c.entries.len(), 1);
			assert_eq!(c.entries[0].subscription_id, sub.to_string());
		}
		other => panic!("expected the pending Change first, got {:?}", other),
	}
	match next_event(&mut rx) {
		subscription_event::Event::SubscriptionClosed(m) => {
			assert_eq!(m.subscription_id, sub.to_string())
		}
		other => panic!("expected SubscriptionClosed, got {:?}", other),
	}
	assert!(rx.try_recv().is_err(), "nothing may follow the close");
}

#[tokio::test]
async fn test_warming_buffers_until_promote() {
	let (registry, connection_id, sink, mut rx) = registry_with_sink();

	let sub = SubscriptionId(7001);
	registry.subscribe(sub, connection_id, sink, WireFormat::Rbcf, Some(16), Duration::zero(), Duration::zero());

	assert!(matches!(
		deliver(&registry, &sub, DiffType::Insert, single_int_columns("v", 1)),
		DeliveryResult::Delivered
	));
	assert!(matches!(
		deliver(&registry, &sub, DiffType::Insert, single_int_columns("v", 2)),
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
		subscription_event::Event::Change(c) => {
			assert_eq!(c.entries.len(), 1, "both buffered changes travel in the one entry");
			assert_eq!(c.entries[0].subscription_id, sub.to_string());
		}
		other => panic!("expected Change, got {:?}", other),
	}
	assert!(rx.try_recv().is_err());

	assert!(matches!(
		deliver(&registry, &sub, DiffType::Insert, single_int_columns("v", 3)),
		DeliveryResult::Delivered
	));
	registry.flush();
	assert!(matches!(next_event(&mut rx), subscription_event::Event::Change(_)));
}

#[tokio::test]
async fn test_warming_overflow_marks_subscription() {
	let (registry, connection_id, sink, _rx) = registry_with_sink();

	let sub = SubscriptionId(7002);
	registry.subscribe(sub, connection_id, sink, WireFormat::Rbcf, Some(2), Duration::zero(), Duration::zero());

	deliver(&registry, &sub, DiffType::Insert, single_int_columns("v", 1));
	deliver(&registry, &sub, DiffType::Insert, single_int_columns("v", 2));
	deliver(&registry, &sub, DiffType::Insert, single_int_columns("v", 3));

	match registry.promote_to_live(sub) {
		PromoteResult::Overflowed => {}
		other => panic!("expected Overflowed, got {:?}", other),
	}
}

fn frame_from_batch(batch: RecordBatch) -> Frame {
	let (layout, rows) = split_batch(&batch).unwrap();
	Frame {
		layout: Arc::new(layout),
		rows,
		op: None,
	}
}
