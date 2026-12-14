// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::id::buffer::QueueId;
use reifydb_engine::queue::wake::QueueWakeRegistry;
use reifydb_runtime::{actor::mailbox::ActorRef, sync::waiter::WaiterHandle};

use crate::consumer::run::{ConsumerMessage, wake};

pub(crate) struct Park {
	registry: QueueWakeRegistry,
	queue: QueueId,
	waiter: Arc<WaiterHandle>,
}

impl Park {
	pub(crate) fn park(registry: QueueWakeRegistry, queue: QueueId, actor: ActorRef<ConsumerMessage>) -> Self {
		let waiter = Arc::new(WaiterHandle::with_callback(Box::new(move || {
			wake(&actor, ConsumerMessage::Claim);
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
