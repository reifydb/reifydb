// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::queue::wake::QueueWakeRegistry;
use reifydb_model::interface::catalog::id::buffer::QueueId;
use reifydb_runtime::sync::waiter::WaiterHandle;

use crate::consumer::{run::ConsumerMessage, state::ConsumerShared};

pub(crate) struct Park {
	registry: QueueWakeRegistry,
	queue: QueueId,
	waiter: Arc<WaiterHandle>,
}

impl Park {
	pub(crate) fn park(registry: QueueWakeRegistry, shared: Arc<ConsumerShared>) -> Self {
		let queue = shared.queue;
		let waiter = Arc::new(WaiterHandle::with_callback(Box::new(move || {
			shared.wake(ConsumerMessage::Claim);
		})));
		registry.register(queue, waiter.clone());

		Self {
			registry,
			queue,
			waiter,
		}
	}
}

impl Drop for Park {
	fn drop(&mut self) {
		self.registry.deregister(self.queue, &self.waiter);
	}
}
