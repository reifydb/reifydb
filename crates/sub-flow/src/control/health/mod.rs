// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::flow::{FlowId, FlowStatus},
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, duration::Duration, identity::IdentityId},
};

#[derive(Clone, Default)]
pub struct FlowHealthRegistry {
	stalled: Arc<Mutex<BTreeSet<FlowId>>>,
	stalls: Arc<AtomicU64>,
}

impl FlowHealthRegistry {
	pub fn new() -> Self {
		Self {
			stalled: Arc::new(Mutex::new(BTreeSet::new())),
			stalls: Arc::new(AtomicU64::new(0)),
		}
	}

	pub fn mark_stalled(&self, flow_id: FlowId) {
		if self.stalled.lock().insert(flow_id) {
			self.stalls.fetch_add(1, Ordering::Relaxed);
		}
	}

	pub fn clear_stall(&self, flow_id: FlowId) {
		self.stalled.lock().remove(&flow_id);
	}

	pub fn clear(&self, flow_id: FlowId) {
		self.stalled.lock().remove(&flow_id);
	}

	pub fn stalled(&self) -> Vec<FlowId> {
		self.stalled.lock().iter().copied().collect()
	}

	pub fn stalled_count(&self) -> usize {
		self.stalled.lock().len()
	}

	pub fn stalls(&self) -> u64 {
		self.stalls.load(Ordering::Relaxed)
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stall {
	pub cursor: CommitVersion,
	pub pending: u64,
}

pub struct StallWatch {
	flow_id: FlowId,
	timeout: Duration,
	cursor: CommitVersion,
	since: Option<DateTime>,
	reported: bool,
}

impl StallWatch {
	pub fn new(flow_id: FlowId, cursor: CommitVersion, timeout: Duration) -> Self {
		Self {
			flow_id,
			timeout,
			cursor,
			since: None,
			reported: false,
		}
	}

	pub fn observe(
		&mut self,
		health: &FlowHealthRegistry,
		cursor: CommitVersion,
		safe: CommitVersion,
		now: DateTime,
	) -> Option<Stall> {
		if safe <= cursor {
			self.clear(health);
			return None;
		}
		if cursor != self.cursor {
			self.cursor = cursor;
			self.clear(health);
		}
		let since = *self.since.get_or_insert(now);
		if self.reported || now - since < self.timeout {
			return None;
		}
		self.reported = true;
		health.mark_stalled(self.flow_id);
		Some(Stall {
			cursor,
			pending: safe.0.saturating_sub(cursor.0),
		})
	}

	fn clear(&mut self, health: &FlowHealthRegistry) {
		if self.reported {
			health.clear_stall(self.flow_id);
		}
		self.since = None;
		self.reported = false;
	}
}

impl MetricsCollector for FlowHealthRegistry {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		out.push(MetricsSample::count("flow_health", "stalled", self.stalled_count() as u64));
		out.push(MetricsSample::counter("flow_health", "stalls", self.stalls()));
	}
}

pub fn stored_poisoned(engine: &StandardEngine) -> Result<Vec<(FlowId, String)>, ValueError> {
	let mut query = engine.begin_query(IdentityId::system())?;
	let flows = engine.catalog().list_flows_all(&mut Transaction::Query(&mut query))?;
	Ok(flows.into_iter()
		.filter_map(|flow| match flow.status {
			FlowStatus::Active => None,
			FlowStatus::Poisoned {
				reason,
			} => Some((flow.id, reason)),
		})
		.collect())
}

pub struct PoisonedFlowsCollector {
	engine: StandardEngine,
}

impl PoisonedFlowsCollector {
	pub fn new(engine: StandardEngine) -> Self {
		Self {
			engine,
		}
	}
}

impl MetricsCollector for PoisonedFlowsCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let poisoned = stored_poisoned(&self.engine)
			.unwrap_or_else(|e| panic!("flow health metrics cannot list the poisoned flows: {e}"));
		out.push(MetricsSample::count("flow_health", "poisoned", poisoned.len() as u64));
	}
}

#[cfg(test)]
mod tests;
