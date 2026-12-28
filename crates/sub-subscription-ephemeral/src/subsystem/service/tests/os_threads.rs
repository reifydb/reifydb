// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::CommitVersion;

use super::*;
use crate::{
	consumer::{EphemeralSubscriptionCommitLogConsumer, tests::TERMINATE_INTERLOCK},
	delivery::DeliveryBuffer,
	reset::Resets,
	tracker::EphemeralSubscriptionSourceTracker,
};

#[test]
fn an_ephemeral_subscribe_racing_an_overtaken_terminate_ends_live_or_terminated_never_dead() {
	let t = TestEngine::new();
	let spawner = t.inner().spawner();
	let flows: Arc<Mutex<BTreeSet<FlowId>>> = Arc::new(Mutex::new(BTreeSet::new()));
	let worker = spawner.spawn_signal(
		"recording-worker",
		RecordingWorker {
			flows: flows.clone(),
		},
	);
	let store = Arc::new(EphemeralSubscriptionStore::new(StoreCapacity::new(16)));
	let position_tracker = EphemeralSubscriptionPositionTracker::new();
	let subscribed = EphemeralSubscribedObjects::new();
	let state = Arc::new(EphemeralSubscriptionState {
		store: store.clone(),
		workers: vec![worker.actor_ref().clone()],
		ephemeral_subscription_flows: RwLock::new(HashMap::new()),
		multi: t.inner().multi_owned(),
		position_tracker: position_tracker.clone(),
		subscribed: subscribed.clone(),
		spawner: spawner.clone(),
		resets: Resets::default(),
	});
	let consumer = EphemeralSubscriptionCommitLogConsumer::new(
		t.inner().clone(),
		vec![worker.actor_ref().clone()],
		EphemeralSubscriptionSourceTracker::new(),
		position_tracker,
		store.clone(),
		Arc::new(DeliveryBuffer::new(store.clone())),
		subscribed,
	);
	let (registered_tx, registered_rx) = mpsc::channel();
	let racer_state = state.clone();
	let engine = t.inner().clone();
	let racer: Arc<Mutex<Option<thread::JoinHandle<()>>>> = Arc::new(Mutex::new(None));
	let racer_slot = racer.clone();
	TERMINATE_INTERLOCK.with(|slot| {
		*slot.borrow_mut() = Some(Box::new(move || {
			let handle = thread::spawn(move || {
				let service = EphemeralSubscriptionServiceImpl {
					state: racer_state,
				};
				let mut query = engine.begin_query(IdentityId::system()).expect("begin query");
				service.register_ephemeral_subscription(
					FlowDag::builder(FlowId(SUBSCRIPTION.0)).build(),
					context(),
					&mut Transaction::Query(&mut query),
				)
				.expect("the racing subscribe registers");
				let _ = registered_tx.send(());
			});
			*racer_slot.lock() = Some(handle);
			let _ = registered_rx.recv_timeout(Duration::from_milliseconds(500).unwrap().to_std());
		}));
	});
	let (terminated_tx, terminated_rx) = mpsc::channel();

	consumer.overtaken(
		CommitVersion(1),
		CommitVersion(2),
		Box::new(move |result| {
			let _ = terminated_tx.send(result);
		}),
	);

	terminated_rx
		.recv_timeout(Duration::from_seconds(5).unwrap().to_std())
		.expect("the terminate barrier replies")
		.expect("every worker terminates");
	racer.lock().take().expect("the interlock ran the racing subscribe").join().expect("the racer finishes");
	let in_store = store.contains(&SUBSCRIPTION);
	let on_worker = flows.lock().contains(&FlowId(SUBSCRIPTION.0));
	assert_eq!(
		in_store, on_worker,
		"a subscription in the store must have its flow on the worker and the reverse: in store={in_store}, on worker={on_worker}"
	);
}
