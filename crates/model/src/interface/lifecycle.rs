// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

#[derive(Clone)]
pub struct LifecycleTrigger {
	run: Arc<dyn Fn() + Send + Sync>,
	settle: Arc<dyn Fn() + Send + Sync>,
}

impl LifecycleTrigger {
	pub fn new<R, S>(run: R, settle: S) -> Self
	where
		R: Fn() + Send + Sync + 'static,
		S: Fn() + Send + Sync + 'static,
	{
		Self {
			run: Arc::new(run),
			settle: Arc::new(settle),
		}
	}

	pub fn run_all(&self) {
		(self.run)()
	}

	pub fn settle(&self) {
		(self.settle)()
	}
}
