// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, sync::Arc};

use reifydb_model::lifecycle::task::LifecycleTask;
use reifydb_runtime::sync::mutex::Mutex;

#[derive(Clone)]
pub struct LifecycleRegistry {
	tasks: Arc<Mutex<Vec<Box<dyn LifecycleTask>>>>,
}

impl LifecycleRegistry {
	pub fn new() -> Self {
		Self {
			tasks: Arc::new(Mutex::new(Vec::new())),
		}
	}

	pub fn register(&self, task: Box<dyn LifecycleTask>) {
		self.tasks.lock().push(task);
	}

	pub fn take(&self) -> Vec<Box<dyn LifecycleTask>> {
		take(&mut *self.tasks.lock())
	}

	pub fn is_empty(&self) -> bool {
		self.tasks.lock().is_empty()
	}

	pub fn len(&self) -> usize {
		self.tasks.lock().len()
	}
}

impl Default for LifecycleRegistry {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
mod tests;
