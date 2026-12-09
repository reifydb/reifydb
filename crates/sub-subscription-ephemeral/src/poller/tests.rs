// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	sync::atomic::{AtomicBool, Ordering},
};

use arrow_array::RecordBatch;
use reifydb_core::value::{batch::batch, column::factory::uint8};
use reifydb_value::{
	error::Diagnostic,
	value::{Value, column_view::ColumnView, diff_type::DiffType},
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
		columns: RecordBatch,
	) -> DeliveryResult {
		if self.disconnected.load(Ordering::SeqCst) {
			return DeliveryResult::Disconnected;
		}
		self.delivered.lock().push((*subscription, first_value(&columns)));
		DeliveryResult::Delivered
	}

	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId> {
		self.active.lock().clone()
	}

	fn terminate(&self, subscription: &EphemeralSubscriptionId, _diagnostic: Diagnostic) {
		self.terminated.lock().push(*subscription);
	}
}

fn columns(value: u8) -> RecordBatch {
	batch(vec![uint8("test", vec![value])]).unwrap()
}

fn first_value(columns: &RecordBatch) -> u8 {
	let first = ColumnView::try_from((columns.column(0), columns.schema_ref().field(0))).expect("one column");
	match first.get_value(0) {
		Value::Uint8(value) => value,
		other => panic!("expected Uint8, got {other:?}"),
	}
}

fn stage(id: EphemeralSubscriptionId, values: &[u8]) -> HashMap<EphemeralSubscriptionId, Vec<StagedBatch>> {
	let mut staged = HashMap::new();
	staged.insert(id, values.iter().copied().map(|value| (DiffType::Insert, columns(value))).collect());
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
