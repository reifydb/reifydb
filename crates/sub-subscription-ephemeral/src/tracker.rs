// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	sync::Arc,
};

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{id::ephemeral_subscription::EphemeralSubscriptionId, object::ObjectId},
};
use reifydb_runtime::sync::rwlock::RwLock;
use reifydb_value::reifydb_assertions;

#[derive(Clone)]
pub struct EphemeralSubscriptionSourceTracker {
	inner: Arc<EphemeralSubscriptionSourceTrackerInner>,
}

#[derive(Default)]
struct EphemeralSubscriptionSourceTrackerInner {
	versions: RwLock<BTreeMap<ObjectId, CommitVersion>>,
}

impl EphemeralSubscriptionSourceTracker {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(EphemeralSubscriptionSourceTrackerInner::default()),
		}
	}

	pub fn update(&self, object_id: ObjectId, version: CommitVersion) {
		let mut versions = self.inner.versions.write();
		versions
			.entry(object_id)
			.and_modify(|v| {
				reifydb_assertions! {
					let prev = v.0;
					let new = version.0;
					assert!(
						new >= prev,
						"source shape version moved backwards for shape {:?}: a monotonic tracker must never decrease (prev={prev} new={new})",
						object_id
					);
				}
				if version.0 > v.0 {
					*v = version;
				}
			})
			.or_insert(version);
	}

	pub fn all(&self) -> BTreeMap<ObjectId, CommitVersion> {
		let versions = self.inner.versions.read();
		versions.clone()
	}
}

impl Default for EphemeralSubscriptionSourceTracker {
	fn default() -> Self {
		Self::new()
	}
}

#[derive(Clone)]
pub struct EphemeralSubscriptionPositionTracker {
	inner: Arc<EphemeralSubscriptionPositionTrackerInner>,
}

#[derive(Default)]
struct EphemeralSubscriptionPositionTrackerInner {
	positions: RwLock<BTreeMap<EphemeralSubscriptionId, CommitVersion>>,
}

impl EphemeralSubscriptionPositionTracker {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(EphemeralSubscriptionPositionTrackerInner::default()),
		}
	}

	pub fn update(&self, ephemeral_subscription_id: EphemeralSubscriptionId, version: CommitVersion) {
		let mut positions = self.inner.positions.write();
		positions
			.entry(ephemeral_subscription_id)
			.and_modify(|v| {
				if version.0 > v.0 {
					*v = version;
				}
			})
			.or_insert(version);
	}

	pub fn remove(&self, ephemeral_subscription_id: &EphemeralSubscriptionId) {
		self.inner.positions.write().remove(ephemeral_subscription_id);
	}

	pub fn all(&self) -> BTreeMap<EphemeralSubscriptionId, CommitVersion> {
		let positions = self.inner.positions.read();
		positions.clone()
	}
}

impl Default for EphemeralSubscriptionPositionTracker {
	fn default() -> Self {
		Self::new()
	}
}

#[derive(Clone)]
pub struct EphemeralSubscribedObjects {
	inner: Arc<RwLock<EphemeralSubscribedObjectsInner>>,
}

#[derive(Default)]
struct EphemeralSubscribedObjectsInner {
	by_ephemeral_subscription: HashMap<EphemeralSubscriptionId, BTreeSet<ObjectId>>,
	counts: BTreeMap<ObjectId, usize>,
}

impl EphemeralSubscribedObjects {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(RwLock::new(EphemeralSubscribedObjectsInner::default())),
		}
	}

	pub fn register(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		objects: impl IntoIterator<Item = ObjectId>,
	) {
		let objects: BTreeSet<ObjectId> = objects.into_iter().collect();
		let mut inner = self.inner.write();
		for object in &objects {
			*inner.counts.entry(*object).or_insert(0) += 1;
		}
		inner.by_ephemeral_subscription.insert(ephemeral_subscription_id, objects);
	}

	pub fn unregister(&self, ephemeral_subscription_id: &EphemeralSubscriptionId) {
		let mut inner = self.inner.write();
		if let Some(objects) = inner.by_ephemeral_subscription.remove(ephemeral_subscription_id) {
			release(&mut inner.counts, objects);
		}
	}

	pub fn readers_of(&self, object: &ObjectId) -> Vec<EphemeralSubscriptionId> {
		self.inner
			.read()
			.by_ephemeral_subscription
			.iter()
			.filter(|(_, objects)| objects.contains(object))
			.map(|(id, _)| *id)
			.collect()
	}

	pub fn snapshot(&self) -> BTreeSet<ObjectId> {
		self.inner.read().counts.keys().copied().collect()
	}
}

impl Default for EphemeralSubscribedObjects {
	fn default() -> Self {
		Self::new()
	}
}

fn release(counts: &mut BTreeMap<ObjectId, usize>, objects: BTreeSet<ObjectId>) {
	for object in objects {
		if let Some(count) = counts.get_mut(&object) {
			*count -= 1;
			if *count == 0 {
				counts.remove(&object);
			}
		}
	}
}
