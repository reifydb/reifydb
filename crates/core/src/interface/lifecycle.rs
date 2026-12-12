// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

#[derive(Clone)]
pub struct LifecycleTrigger {
	run: Arc<dyn Fn() + Send + Sync>,
}

impl LifecycleTrigger {
	pub fn new<F>(run: F) -> Self
	where
		F: Fn() + Send + Sync + 'static,
	{
		Self {
			run: Arc::new(run),
		}
	}

	pub fn run_all(&self) {
		(self.run)()
	}
}
