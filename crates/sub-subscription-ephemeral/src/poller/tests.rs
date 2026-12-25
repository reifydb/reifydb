// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::atomic::{AtomicBool, Ordering},
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_value::{
	error::Diagnostic,
	value::{
		Value,
		diff_type::DiffType,
		value_type::{ValueType, field::FieldType},
	},
};

use super::*;
use crate::store::{HydrationGuard, store_capacity::StoreCapacity};

struct RecordingDelivery {
	active: Mutex<Vec<EphemeralSubscriptionId>>,
	delivered: Mutex<Vec<(EphemeralSubscriptionId, u8)>>,
	terminated: Mutex<Vec<EphemeralSubscriptionId>>,
	disconnected: AtomicBool,
}

impl RecordingDelivery {
	fn with_active(ids: &[EphemeralSubscriptionId]) -> Self {
		Self {
			active: Mutex::new(ids.to_vec()),
			delivered: Mutex::new(Vec::new()),
			terminated: Mutex::new(Vec::new()),
			disconnected: AtomicBool::new(false),
		}
	}

	fn values(&self) -> Vec<u8> {
		self.delivered.lock().iter().map(|(_, value)| *value).collect()
	}
}

impl EphemeralSubscriptionDelivery for RecordingDelivery {
	fn try_deliver(
		&self,
		subscription: &EphemeralSubscriptionId,
		_op: DiffType,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DeliveryResult {
		if self.disconnected.load(Ordering::SeqCst) {
			return DeliveryResult::Disconnected;
		}
		self.delivered.lock().push((*subscription, first_value(&layout, &rows)));
		DeliveryResult::Delivered
	}

	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId> {
		self.active.lock().clone()
	}

	fn terminate(&self, subscription: &EphemeralSubscriptionId, _diagnostic: Diagnostic) {
		self.terminated.lock().push(*subscription);
	}
}

fn columns(value: u8) -> (Arc<RowLayout>, Vec<Row>) {
	let layout = RowLayout::overlay([("test".to_string(), FieldType::from(ValueType::Uint8))]).unwrap();
	(Arc::new(layout), vec![Row::new(Default::default(), [Value::Uint8(value)].into_iter().collect())])
}

fn first_value(layout: &RowLayout, rows: &[Row]) -> u8 {
	match rows[0].value(layout.columns()[0].slot) {
		Value::Uint8(value) => value,
		other => panic!("expected Uint8, got {other:?}"),
	}
}

fn stage(id: EphemeralSubscriptionId, values: &[u8]) -> HashMap<EphemeralSubscriptionId, Vec<StagedBatch>> {
	let mut staged = HashMap::new();
	staged.insert(
		id,
		values.iter()
			.copied()
			.map(|value| {
				let (layout, rows) = columns(value);
				(DiffType::Insert, layout, rows)
			})
			.collect(),
	);
	staged
}

fn fixture(
	capacity: usize,
	batch_size: usize,
) -> (Arc<EphemeralSubscriptionStore>, EphemeralSubscriptionId, StoreBackedPoller) {
	let store = Arc::new(EphemeralSubscriptionStore::new(StoreCapacity::new(capacity)));
	let id = store.next_id();
	store.register(id);
	let poller = StoreBackedPoller::new(store.clone(), batch_size);
	(store, id, poller)
}

#[test]
fn poll_all_delivers_every_staged_batch_in_order() {
	let (store, id, poller) = fixture(16, 100);
	let delivery = RecordingDelivery::with_active(&[id]);

	store.commit_staged(stage(id, &[1, 2, 3]));
	poller.poll_all(&delivery);

	assert_eq!(delivery.values(), vec![1, 2, 3], "every staged batch must be delivered, in order");
	assert_eq!(store.pending_batches(), 0, "a delivered batch must leave the queue");
}

#[test]
fn poll_all_skips_a_hydrating_ephemeral_subscription_until_hydration_ends() {
	let (store, id, poller) = fixture(16, 100);
	let delivery = RecordingDelivery::with_active(&[id]);

	let guard = HydrationGuard::new(&store, id);
	store.commit_staged(stage(id, &[1]));
	poller.poll_all(&delivery);
	assert!(delivery.values().is_empty(), "a hydrating subscription must not be delivered to");
	assert_eq!(store.pending_batches(), 1, "its batch must be held, not dropped");

	drop(guard);
	poller.poll_all(&delivery);
	assert_eq!(delivery.values(), vec![1], "once hydration ends the held batch must be delivered");
}

#[test]
fn poll_all_terminates_an_overrun_ephemeral_subscription_and_stops_tracking_it() {
	let (store, id, poller) = fixture(2, 100);
	let delivery = RecordingDelivery::with_active(&[id]);

	store.commit_staged(stage(id, &[1]));
	store.commit_staged(stage(id, &[2]));
	store.commit_staged(stage(id, &[3]));
	assert!(store.overrun(&id).is_some(), "the fixture must actually have overrun");

	poller.poll_all(&delivery);

	assert_eq!(delivery.terminated.lock().clone(), vec![id], "an overrun subscription must be terminated");
	assert!(!store.contains(&id), "a terminated subscription must be unregistered");
	assert!(delivery.values().is_empty(), "no partial batch may be delivered after an overrun");
}

#[test]
fn poll_all_terminates_a_failed_ephemeral_subscription_once() {
	// A failure that stays registered would close the subscription again on every poll.
	let (store, id, poller) = fixture(16, 100);
	let delivery = RecordingDelivery::with_active(&[id]);

	store.commit_staged(stage(id, &[1]));
	store.fail(&id, Diagnostic::default());
	poller.poll_all(&delivery);
	poller.poll_all(&delivery);

	assert_eq!(delivery.terminated.lock().clone(), vec![id], "a failed subscription must be terminated once");
	assert!(!store.contains(&id), "a terminated subscription must be unregistered");
	assert!(delivery.values().is_empty(), "no row may be delivered after a failure");
}

#[test]
fn poll_all_unregisters_an_ephemeral_subscription_whose_sink_disconnected() {
	let (store, id, poller) = fixture(16, 100);
	let delivery = RecordingDelivery::with_active(&[id]);
	delivery.disconnected.store(true, Ordering::SeqCst);

	store.commit_staged(stage(id, &[1]));
	poller.poll_all(&delivery);

	assert!(!store.contains(&id), "a disconnected subscription must be unregistered");
}

#[test]
fn poll_all_delivers_no_more_than_the_batch_size_per_cycle() {
	let (store, id, poller) = fixture(16, 2);
	let delivery = RecordingDelivery::with_active(&[id]);

	store.commit_staged(stage(id, &[1, 2, 3, 4, 5]));

	poller.poll_all(&delivery);
	assert_eq!(delivery.values(), vec![1, 2], "one cycle delivers at most the batch size");
	assert_eq!(store.pending_batches(), 3, "the remainder must stay queued");

	poller.poll_all(&delivery);
	assert_eq!(delivery.values(), vec![1, 2, 3, 4], "the next cycle continues where it left off");
}
