// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use dashmap::{DashMap, DashSet, mapref::entry::Entry};
use reifydb_model::interface::catalog::object::ObjectId;

use super::{HydrateRule, WatermarkValue};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Watermark<V> {
	Provisional(V),
	Settled(V),
}

#[derive(Clone)]
pub struct WatermarkMap<V> {
	inner: Arc<DashMap<ObjectId, Watermark<V>>>,
	removed: Arc<DashSet<ObjectId>>,
	generation: Arc<AtomicU64>,
	persisted: Arc<AtomicU64>,
}

impl<V> Watermark<V> {
	fn parts(&self) -> (&V, bool) {
		match self {
			Watermark::Provisional(value) => (value, true),
			Watermark::Settled(value) => (value, false),
		}
	}
}

impl<V> Default for WatermarkMap<V> {
	fn default() -> Self {
		Self {
			inner: Arc::new(DashMap::new()),
			removed: Arc::new(DashSet::new()),
			generation: Arc::new(AtomicU64::new(0)),
			persisted: Arc::new(AtomicU64::new(0)),
		}
	}
}

impl<V: WatermarkValue> WatermarkMap<V> {
	pub fn advance(&self, object: ObjectId, next: V) {
		let changed = match self.inner.entry(object) {
			Entry::Occupied(mut slot) => {
				let (current, provisional) = slot.get().parts();
				match V::merge(*current, provisional, next) {
					Some(value) => {
						slot.insert(Watermark::Settled(value));
						true
					}
					None => false,
				}
			}
			Entry::Vacant(slot) => {
				slot.insert(Watermark::Settled(next));
				true
			}
		};
		if changed {
			self.generation.fetch_add(1, Ordering::AcqRel);
		}
	}

	pub fn get(&self, object: ObjectId) -> Option<Watermark<V>> {
		self.inner.get(&object).map(|slot| *slot)
	}

	pub fn remove(&self, object: ObjectId) {
		self.inner.remove(&object);
		self.removed.insert(object);
		self.generation.fetch_add(1, Ordering::AcqRel);
	}

	pub fn entries(&self) -> Vec<(ObjectId, V)> {
		self.inner.iter().map(|slot| (*slot.key(), *slot.value().parts().0)).collect()
	}

	pub fn unpersisted(&self) -> Option<(u64, Vec<(ObjectId, V)>, Vec<ObjectId>)> {
		let generation = self.generation.load(Ordering::Acquire);
		if generation == self.persisted.load(Ordering::Acquire) {
			return None;
		}
		Some((generation, self.entries(), self.removed.iter().map(|object| *object).collect()))
	}

	pub fn mark_persisted(&self, generation: u64, removed: &[ObjectId]) {
		for object in removed {
			self.removed.remove(object);
		}
		self.persisted.fetch_max(generation, Ordering::AcqRel);
	}

	pub fn hydrate(&self, entries: Vec<(ObjectId, V)>, rule: HydrateRule) {
		let held = |value| match rule {
			HydrateRule::Floor => Watermark::Settled(value),
			HydrateRule::Provisional => Watermark::Provisional(value),
		};
		for (object, next) in entries {
			match self.inner.entry(object) {
				Entry::Occupied(mut slot) => {
					if let Some(value) = V::merge(*slot.get().parts().0, false, next) {
						slot.insert(held(value));
					}
				}
				Entry::Vacant(slot) => {
					slot.insert(held(next));
				}
			}
		}
	}
}

#[cfg(test)]
mod tests;
