// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod map;
pub mod metrics;

use dashmap::{DashMap, DashSet};
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::queue::{QUEUE_COUNT, QUEUES, queue_slot},
		state::KeyspaceId,
	},
};
use reifydb_runtime::sync::mutex::Mutex;

use crate::queue::{map::Queue, metrics::QueueMetrics};

#[derive(Default)]
pub struct QueueStore {
	operators: DashMap<OperatorId, Mutex<OperatorQueues>>,
	wheels: DashSet<OperatorId>,
}

pub struct OperatorQueues {
	queues: [Queue; QUEUE_COUNT],
}

impl OperatorQueues {
	fn new() -> Self {
		Self {
			queues: QUEUES.map(|spec| Queue::new(&spec)),
		}
	}
}

impl QueueStore {
	pub fn push(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8], row: EncodedPodRow) {
		let slot = slot(queue);
		let queues = self.operators.entry(operator).or_insert_with(|| Mutex::new(OperatorQueues::new()));
		let mut queues = queues.lock();
		queues.queues[slot].push(key, row);
		if queue == KeyspaceId::TIMER_WHEEL {
			self.wheels.insert(operator);
		}
	}

	pub fn remove(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8]) -> Option<EncodedPodRow> {
		let slot = slot(queue);
		let queues = self.operators.get(&operator)?;
		let mut queues = queues.lock();
		let removed = queues.queues[slot].remove(key);
		if queue == KeyspaceId::TIMER_WHEEL && queues.queues[slot].is_empty() {
			self.wheels.remove(&operator);
		}
		removed
	}

	pub fn snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> Queue {
		let slot = slot(queue);
		match self.operators.get(&operator) {
			Some(queues) => queues.lock().queues[slot].clone(),
			None => Queue::new(&QUEUES[slot]),
		}
	}

	pub fn wheels(&self) -> Vec<OperatorId> {
		self.wheels.iter().map(|operator| *operator).collect()
	}

	pub fn metrics(&self) -> Vec<QueueMetrics> {
		let mut metrics = Vec::new();
		for entry in self.operators.iter() {
			let queues = entry.value().lock();
			for (spec, queue) in QUEUES.iter().zip(queues.queues.iter()) {
				if queue.is_empty() {
					continue;
				}
				metrics.push(QueueMetrics {
					operator: *entry.key(),
					queue: spec.id,
					entries: queue.entries(),
					bytes: queue.bytes(),
				});
			}
		}
		metrics
	}
}

fn slot(queue: KeyspaceId) -> usize {
	queue_slot(queue).unwrap_or_else(|| panic!("keyspace {} is not a queue", queue.name()))
}

#[cfg(test)]
mod tests;
