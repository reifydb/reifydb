// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{operator_queue::OperatorQueueStore, persistent::PersistentTier};

impl OperatorQueueStore {
	pub fn load(&self, persistent: &PersistentTier) {
		persistent
			.load_operator_queues(&mut |operator, queue, key, row| self.insert(operator, queue, key, row));
		for entry in self.operators.iter() {
			let mut queues = entry.value().lock();
			let loaded = queues.queues.clone();
			queues.flushed = loaded;
		}
	}
}
