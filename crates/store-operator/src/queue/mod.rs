// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod coalesce;
mod load;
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

use crate::queue::{
	coalesce::{QueueChanges, coalesce},
	map::Queue,
	metrics::QueueMetrics,
};

#[derive(Default)]
pub struct QueueStore {
	operators: DashMap<OperatorId, Mutex<OperatorQueues>>,
	wheels: DashSet<OperatorId>,
	dirty: DashSet<OperatorId>,
}

pub struct OperatorQueues {
	queues: [Queue; QUEUE_COUNT],
	flushed: [Queue; QUEUE_COUNT],
	in_flight: Option<[Queue; QUEUE_COUNT]>,
}

pub struct FrozenQueues {
	operator: OperatorId,
	flushed: [Queue; QUEUE_COUNT],
	current: [Queue; QUEUE_COUNT],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueFlush {
	pub operator: OperatorId,
	pub queue: KeyspaceId,
	pub changes: QueueChanges,
}

impl FrozenQueues {
	pub fn changes(&self) -> Vec<QueueFlush> {
		QUEUES.iter()
			.enumerate()
			.filter_map(|(slot, spec)| {
				let changes = coalesce(&self.flushed[slot], &self.current[slot]);
				(!changes.is_empty()).then(|| QueueFlush {
					operator: self.operator,
					queue: spec.id,
					changes,
				})
			})
			.collect()
	}
}

impl OperatorQueues {
	fn new() -> Self {
		Self {
			queues: QUEUES.map(|spec| Queue::new(&spec)),
			flushed: QUEUES.map(|spec| Queue::new(&spec)),
			in_flight: None,
		}
	}
}

impl QueueStore {
	pub fn push(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8], row: EncodedPodRow) {
		self.insert(operator, queue, key, row);
		self.dirty.insert(operator);
	}

	fn insert(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8], row: EncodedPodRow) {
		let slot = slot(queue);
		let queues = self.operators.entry(operator).or_insert_with(|| Mutex::new(OperatorQueues::new()));
		let mut queues = queues.lock();
		queues.queues[slot].push(key, row);
		if queue == KeyspaceId::QUEUE_TIMER_WHEEL {
			self.wheels.insert(operator);
		}
	}

	pub fn remove(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8]) -> Option<EncodedPodRow> {
		let slot = slot(queue);
		let queues = self.operators.get(&operator)?;
		let mut queues = queues.lock();
		let removed = queues.queues[slot].remove(key);
		if queue == KeyspaceId::QUEUE_TIMER_WHEEL && queues.queues[slot].is_empty() {
			self.wheels.remove(&operator);
		}
		if removed.is_some() {
			self.dirty.insert(operator);
		}
		removed
	}

	pub fn contains(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8]) -> bool {
		let slot = slot(queue);
		self.operators.get(&operator).is_some_and(|queues| queues.lock().queues[slot].get(key).is_some())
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

	pub fn freeze(&self) -> Vec<FrozenQueues> {
		let dirty: Vec<OperatorId> = self.dirty.iter().map(|operator| *operator).collect();
		let mut frozen = Vec::with_capacity(dirty.len());
		for operator in dirty {
			self.dirty.remove(&operator);
			let Some(entry) = self.operators.get(&operator) else {
				continue;
			};
			let mut queues = entry.lock();
			let current = queues.queues.clone();
			queues.in_flight = Some(current.clone());
			frozen.push(FrozenQueues {
				operator,
				flushed: queues.flushed.clone(),
				current,
			});
		}
		frozen
	}

	pub fn settle(&self) {
		for entry in self.operators.iter() {
			let mut queues = entry.value().lock();
			if let Some(settled) = queues.in_flight.take() {
				queues.flushed = settled;
			}
		}
	}

	pub fn pending(&self) -> bool {
		!self.dirty.is_empty()
	}

	pub fn drop_operator(&self, operator: OperatorId) {
		self.operators.remove(&operator);
		self.wheels.remove(&operator);
		self.dirty.remove(&operator);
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
