// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_model::lifecycle::class::LifecycleClass;
use reifydb_runtime::sync::mutex::Mutex;

#[derive(Clone)]
pub struct LifecycleCoverage {
	owners: Arc<Mutex<BTreeMap<LifecycleClass, &'static str>>>,
	absences: Arc<Mutex<BTreeMap<LifecycleClass, &'static str>>>,
}

impl LifecycleCoverage {
	pub fn new() -> Self {
		Self {
			owners: Arc::new(Mutex::new(BTreeMap::new())),
			absences: Arc::new(Mutex::new(BTreeMap::new())),
		}
	}

	pub fn cover(&self, class: LifecycleClass, owner: &'static str) {
		self.owners.lock().entry(class).or_insert(owner);
	}

	pub fn absent(&self, class: LifecycleClass, reason: &'static str) {
		self.absences.lock().entry(class).or_insert(reason);
	}

	pub fn owner(&self, class: LifecycleClass) -> Option<&'static str> {
		self.owners.lock().get(&class).copied()
	}

	pub fn absence(&self, class: LifecycleClass) -> Option<&'static str> {
		self.absences.lock().get(&class).copied()
	}

	pub fn is_covered(&self, class: LifecycleClass) -> bool {
		self.owners.lock().contains_key(&class)
	}

	pub fn len(&self) -> usize {
		self.owners.lock().len()
	}

	pub fn is_empty(&self) -> bool {
		self.owners.lock().is_empty()
	}
}

impl Default for LifecycleCoverage {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
mod tests;
