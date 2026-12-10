// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::id::buffer::QueueId;
use reifydb_engine::queue::wake::QueueWakeRegistry;
use reifydb_runtime::sync::waiter::WaiterHandle;
use tokio::sync::oneshot;

pub(crate) struct Park {
	registry: QueueWakeRegistry,
	queue: QueueId,
	waiter: Arc<WaiterHandle>,
	notified: Option<oneshot::Receiver<()>>,
}

impl Park {
	pub(crate) fn park(registry: QueueWakeRegistry, queue: QueueId) -> Self {
		let (sender, receiver) = oneshot::channel();
		let waiter = Arc::new(WaiterHandle::with_callback(Box::new(move || {
			let _ = sender.send(());
		})));
		registry.register(queue, waiter.clone());

		Self {
			registry,
			queue,
			waiter,
			notified: Some(receiver),
		}
	}

	pub(crate) async fn notified(&mut self) {
		if let Some(receiver) = self.notified.take() {
			let _ = receiver.await;
		}
	}
}

impl Drop for Park {
	fn drop(&mut self) {
		self.registry.deregister(self.queue, &self.waiter);
	}
}
