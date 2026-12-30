// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod coalesce;
mod load;
pub mod metrics;

use dashmap::{DashMap, DashSet};
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUE_COUNT, OPERATOR_QUEUES, operator_queue_slot},
		state::KeyspaceId,
	},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_store_api::operator::operator_queue::map::OperatorQueue;

use crate::{
	flush::FlushProbe,
	operator_queue::{
		coalesce::{OperatorQueueChanges, coalesce},
		metrics::OperatorQueueMetrics,
	},
};

#[derive(Default)]
pub struct OperatorQueueStore {
	operators: DashMap<OperatorId, Mutex<OperatorQueueSet>>,
	wheels: DashSet<OperatorId>,
	dirty: DashSet<OperatorId>,
	probe: FlushProbe,
}

pub struct OperatorQueueSet {
	queues: [OperatorQueue; OPERATOR_QUEUE_COUNT],
	flushed: [OperatorQueue; OPERATOR_QUEUE_COUNT],
	in_flight: Option<[OperatorQueue; OPERATOR_QUEUE_COUNT]>,
}

pub struct FrozenOperatorQueues {
	operator: OperatorId,
	flushed: [OperatorQueue; OPERATOR_QUEUE_COUNT],
	current: [OperatorQueue; OPERATOR_QUEUE_COUNT],
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperatorQueueFlush {
	pub operator: OperatorId,
	pub queue: KeyspaceId,
	pub changes: OperatorQueueChanges,
}

impl FrozenOperatorQueues {
	pub fn changes(&self) -> Vec<OperatorQueueFlush> {
		OPERATOR_QUEUES
			.iter()
			.enumerate()
			.filter_map(|(slot, spec)| {
				let changes = coalesce(&self.flushed[slot], &self.current[slot]);
				(!changes.is_empty()).then(|| OperatorQueueFlush {
					operator: self.operator,
					queue: spec.id,
					changes,
				})
			})
			.collect()
	}
}

impl OperatorQueueSet {
	fn new() -> Self {
		Self {
			queues: OPERATOR_QUEUES.map(|spec| OperatorQueue::new(&spec)),
			flushed: OPERATOR_QUEUES.map(|spec| OperatorQueue::new(&spec)),
			in_flight: None,
		}
	}
}

impl OperatorQueueStore {
	pub(crate) fn with_probe(probe: FlushProbe) -> Self {
		Self {
			probe,
			..Self::default()
		}
	}

	pub fn push(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8], row: EncodedPodRow) {
		self.insert(operator, queue, key, row);
		self.dirty.insert(operator);
	}

	fn insert(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8], row: EncodedPodRow) {
		let slot = slot(queue);
		let queues = self.operators.entry(operator).or_insert_with(|| Mutex::new(OperatorQueueSet::new()));
		let mut queues = queues.lock();
		queues.queues[slot].push(key, row);
		if queue == KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL {
			self.wheels.insert(operator);
		}
	}

	pub fn remove(&self, operator: OperatorId, queue: KeyspaceId, key: &[u8]) -> Option<EncodedPodRow> {
		let slot = slot(queue);
		let queues = self.operators.get(&operator)?;
		let mut queues = queues.lock();
		let removed = queues.queues[slot].remove(key);
		if queue == KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL && queues.queues[slot].is_empty() {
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

	pub fn snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue {
		let slot = slot(queue);
		match self.operators.get(&operator) {
			Some(queues) => queues.lock().queues[slot].clone(),
			None => OperatorQueue::new(&OPERATOR_QUEUES[slot]),
		}
	}

	pub fn has_wheel(&self, operator: OperatorId) -> bool {
		self.wheels.contains(&operator)
	}

	pub fn freeze(&self) -> Vec<FrozenOperatorQueues> {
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
			frozen.push(FrozenOperatorQueues {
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

	pub fn operators(&self) -> Vec<OperatorId> {
		self.operators
			.iter()
			.filter(|entry| entry.value().lock().queues.iter().any(|queue| !queue.is_empty()))
			.map(|entry| *entry.key())
			.collect()
	}

	pub fn drop_operator(&self, operator: OperatorId) {
		self.operators.remove(&operator);
		self.probe.on_queues_dropped(operator);
		self.wheels.remove(&operator);
		self.dirty.remove(&operator);
	}

	pub fn metrics(&self) -> Vec<OperatorQueueMetrics> {
		let mut metrics = Vec::new();
		for entry in self.operators.iter() {
			let queues = entry.value().lock();
			for (spec, queue) in OPERATOR_QUEUES.iter().zip(queues.queues.iter()) {
				if queue.is_empty() {
					continue;
				}
				metrics.push(OperatorQueueMetrics {
					operator: *entry.key(),
					queue: spec.id,
					entries: queue.entries(),
					bytes: queue.bytes(),
					rows: queue.rows(),
					memory: queue.memory(),
				});
			}
		}
		metrics
	}
}

fn slot(queue: KeyspaceId) -> usize {
	operator_queue_slot(queue).unwrap_or_else(|| panic!("keyspace {} is not a queue", queue.name()))
}

#[cfg(test)]
mod tests;
