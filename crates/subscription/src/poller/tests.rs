// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	mem,
	sync::{
		atomic::{AtomicBool, Ordering},
		mpsc,
	},
	thread,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_engine_api::ephemeral_subscription::{
	EphemeralSubscriptionContext, EphemeralSubscriptionService, HydrateError, HydrateOutcome, RegistrationDone,
};
use reifydb_model::flow::dag::FlowDag;
use reifydb_transaction_api::{
	multi::lease::VersionLeaseGuard,
	staged::{StagedBatch, StagedCommit},
	transaction::{Transaction, query::QueryTransaction},
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{
		Value,
		change_op::ChangeOp,
		identity::IdentityId,
		value_type::{ValueType, field::FieldType},
	},
};

use super::*;
use crate::store::{HydrationGuard, store_capacity::StoreCapacity};

struct RecordingDelivery {
	active: Mutex<Vec<EphemeralSubscriptionId>>,
	delivered: Mutex<Vec<(EphemeralSubscriptionId, u8)>>,
	terminated: Mutex<Vec<EphemeralSubscriptionId>>,
	ended: Mutex<Vec<EphemeralSubscriptionId>>,
	disconnected: AtomicBool,
}

impl RecordingDelivery {
	fn with_active(ids: &[EphemeralSubscriptionId]) -> Self {
		Self {
			active: Mutex::new(ids.to_vec()),
			delivered: Mutex::new(Vec::new()),
			terminated: Mutex::new(Vec::new()),
			ended: Mutex::new(Vec::new()),
			disconnected: AtomicBool::new(false),
		}
	}

	fn values(&self) -> Vec<u8> {
		self.delivered.lock().iter().map(|(_, value)| *value).collect()
	}
}

impl EphemeralSubscriptionDelivery for RecordingDelivery {
	fn try_deliver(&self, subscription: &EphemeralSubscriptionId, commit: StagedCommit) -> DeliveryResult {
		if self.disconnected.load(Ordering::SeqCst) {
			return DeliveryResult::Disconnected;
		}
		self.delivered.lock().extend(commit.iter().map(
			|StagedBatch {
			         layout,
			         rows,
			         ..
			 }| (*subscription, first_value(layout, rows)),
		));
		DeliveryResult::Delivered
	}

	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId> {
		self.active.lock().clone()
	}

	fn terminate(&self, subscription: &EphemeralSubscriptionId, _diagnostic: Diagnostic) {
		self.terminated.lock().push(*subscription);
		self.ended.lock().push(*subscription);
	}

	fn take_ended(&self) -> Vec<EphemeralSubscriptionId> {
		mem::take(&mut *self.ended.lock())
	}
}

struct RecordingService {
	store: Arc<EphemeralSubscriptionStore>,
	cleaned_up: Mutex<Vec<(EphemeralSubscriptionId, bool)>>,
}

impl EphemeralSubscriptionService for RecordingService {
	fn next_id(&self) -> EphemeralSubscriptionId {
		unreachable!("the poller never subscribes")
	}

	fn register_ephemeral_subscription(
		&self,
		_flow_dag: FlowDag,
		_ctx: EphemeralSubscriptionContext,
		_txn: &mut Transaction<'_>,
	) -> Result<(), ValueError> {
		unreachable!("the poller never subscribes")
	}

	fn register_then(
		&self,
		_flow_dag: FlowDag,
		_ctx: EphemeralSubscriptionContext,
		_txn: QueryTransaction,
		_done: RegistrationDone,
	) {
		unreachable!("the poller never subscribes")
	}

	fn unregister_ephemeral_subscription(&self, id: &EphemeralSubscriptionId) -> Result<bool, ValueError> {
		let store = self.store.clone();
		let (wrote, written) = mpsc::channel();
		thread::spawn(move || {
			store.commit_staged(stage(EphemeralSubscriptionId(u64::MAX), &[1]));
			let _ = wrote.send(());
		});
		let writer_was_free = written.recv_timeout(Duration::from_seconds(5).unwrap().to_std()).is_ok();
		self.cleaned_up.lock().push((*id, writer_was_free));
		Ok(true)
	}

	fn give_back(&self, id: EphemeralSubscriptionId) {
		self.unregister_ephemeral_subscription(&id).expect("the cleanup is recorded");
	}

	fn hydrate(
		&self,
		_sub_id: EphemeralSubscriptionId,
		_identity: IdentityId,
		_lease: VersionLeaseGuard,
	) -> Result<HydrateOutcome, HydrateError> {
		unreachable!("the poller never loads rows")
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

fn stage(id: EphemeralSubscriptionId, values: &[u8]) -> HashMap<EphemeralSubscriptionId, Vec<StagedCommit>> {
	let mut staged = HashMap::new();
	staged.insert(
		id,
		values.iter()
			.copied()
			.map(|value| {
				let (layout, rows) = columns(value);
				vec![StagedBatch {
					op: ChangeOp::Insert,
					layout,
					rows,
					numbers: None,
					lease: None,
				}]
			})
			.collect(),
	);
	staged
}

fn fixture(
	capacity: usize,
	batch_size: usize,
) -> (Arc<EphemeralSubscriptionStore>, EphemeralSubscriptionId, StoreBackedPoller) {
	let (store, id, poller, _) = fixture_with_service(capacity, batch_size);
	(store, id, poller)
}

fn fixture_with_service(
	capacity: usize,
	batch_size: usize,
) -> (Arc<EphemeralSubscriptionStore>, EphemeralSubscriptionId, StoreBackedPoller, Arc<RecordingService>) {
	let store = Arc::new(EphemeralSubscriptionStore::new(StoreCapacity::new(capacity)));
	let id = store.next_id();
	store.register(id);
	let service = Arc::new(RecordingService {
		store: store.clone(),
		cleaned_up: Mutex::new(Vec::new()),
	});
	let poller = StoreBackedPoller::new(store.clone(), service.clone(), batch_size);
	(store, id, poller, service)
}

#[test]
fn poll_all_delivers_every_staged_batch_in_order() {
	let (store, id, poller) = fixture(16, 100);
	let delivery = RecordingDelivery::with_active(&[id]);

	store.commit_staged(stage(id, &[1, 2, 3]));
	poller.poll_all(&delivery);

	assert_eq!(delivery.values(), vec![1, 2, 3], "every staged batch must be delivered, in order");
	assert_eq!(store.pending_commits(), 0, "a delivered batch must leave the queue");
}

#[test]
fn poll_all_skips_a_hydrating_ephemeral_subscription_until_hydration_ends() {
	let (store, id, poller) = fixture(16, 100);
	let delivery = RecordingDelivery::with_active(&[id]);

	let guard = HydrationGuard::new(&store, id);
	store.commit_staged(stage(id, &[1]));
	poller.poll_all(&delivery);
	assert!(delivery.values().is_empty(), "a hydrating subscription must not be delivered to");
	assert_eq!(store.pending_commits(), 1, "its batch must be held, not dropped");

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
	assert_eq!(store.pending_commits(), 3, "the remainder must stay queued");

	poller.poll_all(&delivery);
	assert_eq!(delivery.values(), vec![1, 2, 3, 4], "the next cycle continues where it left off");
}

#[test]
fn poll_all_cleans_up_an_ended_ephemeral_subscription_once_and_after_its_lock_is_released() {
	// Cleanup waits for a worker, and a worker that commits rows waits for this lock: holding it deadlocks both.
	let (store, id, poller, service) = fixture_with_service(16, 100);
	let delivery = RecordingDelivery::with_active(&[id]);

	store.fail(&id, Diagnostic::default());
	poller.poll_all(&delivery);
	poller.poll_all(&delivery);

	assert_eq!(
		service.cleaned_up.lock().clone(),
		vec![(id, true)],
		"exactly one cleanup must run, while a worker can still commit rows"
	);
}
