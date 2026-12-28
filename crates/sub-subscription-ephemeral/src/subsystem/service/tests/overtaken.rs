// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::CommitVersion;

use super::*;
use crate::{
	consumer::EphemeralSubscriptionCommitLogConsumer, delivery::DeliveryBuffer,
	tracker::EphemeralSubscriptionSourceTracker,
};

#[test]
fn a_reader_that_falls_behind_gives_every_subscription_a_reason() {
	// Only removed, the client hears nothing and waits forever for changes that are lost.
	let t = TestEngine::new();
	let store = Arc::new(EphemeralSubscriptionStore::new(StoreCapacity::new(16)));
	let consumer = EphemeralSubscriptionCommitLogConsumer::new(
		t.inner().clone(),
		Vec::new(),
		EphemeralSubscriptionSourceTracker::new(),
		EphemeralSubscriptionPositionTracker::new(),
		store.clone(),
		Arc::new(DeliveryBuffer::new(store.clone())),
		EphemeralSubscribedObjects::new(),
	);
	let subscriptions = [EphemeralSubscriptionId(1), EphemeralSubscriptionId(2)];
	for id in subscriptions {
		store.register(id);
	}

	consumer.overtaken(CommitVersion(1), CommitVersion(2), Box::new(|result| result.expect("terminated")));

	for id in subscriptions {
		assert_eq!(store.failure(&id).map(|reason| reason.code), Some("ESUBS_013".to_string()));
	}
}
