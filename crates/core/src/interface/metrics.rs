// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

#[derive(Clone)]
pub struct MetricsTrigger {
	flush: Arc<dyn Fn() + Send + Sync>,
}

impl MetricsTrigger {
	pub fn new<F>(flush: F) -> Self
	where
		F: Fn() + Send + Sync + 'static,
	{
		Self {
			flush: Arc::new(flush),
		}
	}

	pub fn flush(&self) {
		(self.flush)()
	}
}
