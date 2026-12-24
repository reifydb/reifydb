// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_model::{
	interface::catalog::flow::OperatorId,
	metrics::{
		collect::MetricsCollector,
		heap::{DropCounts, OperatorSample},
		operator::{
			DROPPED_CHANGES_PAST_IMMUTABLE, DROPPED_INSERTS_PAST_SEAL, DROPPED_REFUSED_SESSION_ROWS,
			DROPPED_REMOVES_OF_FORGOTTEN_DISTINCT, DROPPED_REMOVES_PAST_SEAL,
			DROPPED_ROWS_IN_SEALED_WINDOWS, DROPPED_UPDATES_PAST_SEAL, ROW_NUMBER_CACHE_BYTES,
			STATE_DEAD_ENTRIES_WALKED, STATE_MEMORY_ROWS_READ, STATE_PAGE_REQUESTS, STATE_RESIDENT_BYTES,
			STATE_STORED_ROWS_READ,
		},
		sample::MetricsSample,
	},
};
use reifydb_runtime::sync::mutex::Mutex;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadTotals {
	pub stored_rows_read: u64,
	pub memory_rows_read: u64,
	pub dead_entries_walked: u64,
	pub page_requests: u64,
}

impl ReadTotals {
	pub fn add(&mut self, other: ReadTotals) {
		self.stored_rows_read = self.stored_rows_read.saturating_add(other.stored_rows_read);
		self.memory_rows_read = self.memory_rows_read.saturating_add(other.memory_rows_read);
		self.dead_entries_walked = self.dead_entries_walked.saturating_add(other.dead_entries_walked);
		self.page_requests = self.page_requests.saturating_add(other.page_requests);
	}
}

#[derive(Clone)]
pub struct OperatorMetricsRegistry {
	inner: Arc<Mutex<HashMap<OperatorId, OperatorSample>>>,
	reads: Arc<Mutex<HashMap<OperatorId, ReadTotals>>>,
}

impl OperatorMetricsRegistry {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(Mutex::new(HashMap::new())),
			reads: Arc::new(Mutex::new(HashMap::new())),
		}
	}

	pub fn record_sample(&self, operator: OperatorId, sample: OperatorSample) {
		self.inner.lock().insert(operator, sample);
	}

	pub fn unregister(&self, operator: OperatorId) {
		self.inner.lock().remove(&operator);
		self.reads.lock().remove(&operator);
	}

	pub fn samples(&self) -> Vec<(OperatorId, OperatorSample)> {
		let mut out: Vec<(OperatorId, OperatorSample)> =
			self.inner.lock().iter().map(|(operator, sample)| (*operator, *sample)).collect();
		out.sort_by_key(|(operator, _)| *operator);
		out
	}

	pub fn add_reads(&self, totals: HashMap<OperatorId, ReadTotals>) {
		if totals.is_empty() {
			return;
		}
		let mut reads = self.reads.lock();
		for (operator, read) in totals {
			reads.entry(operator).or_default().add(read);
		}
	}

	pub fn reads(&self) -> Vec<(OperatorId, ReadTotals)> {
		let mut out: Vec<(OperatorId, ReadTotals)> =
			self.reads.lock().iter().map(|(operator, totals)| (*operator, *totals)).collect();
		out.sort_by_key(|(operator, _)| *operator);
		out
	}
}

impl Default for OperatorMetricsRegistry {
	fn default() -> Self {
		Self::new()
	}
}

pub struct OperatorMetricsCollector {
	registry: OperatorMetricsRegistry,
}

impl OperatorMetricsCollector {
	pub fn new(registry: OperatorMetricsRegistry) -> Self {
		Self {
			registry,
		}
	}
}

pub(crate) fn push_operator_samples(out: &mut Vec<MetricsSample>, operator: OperatorId, sample: &OperatorSample) {
	if let Some(memory) = sample.memory {
		out.push(MetricsSample::count(
			format!("flow_node::{operator}"),
			"state_entries",
			memory.entries.as_u64(),
		));
		out.push(MetricsSample::bytes(format!("flow_node::{operator}"), STATE_RESIDENT_BYTES, memory.bytes));
	}
	if let Some(memory) = sample.row_number_cache {
		out.push(MetricsSample::count(
			format!("flow_node::{operator}"),
			"row_number_cache_entries",
			memory.entries.as_u64(),
		));
		out.push(MetricsSample::heap(format!("flow_node::{operator}"), ROW_NUMBER_CACHE_BYTES, memory.bytes));
	}
	push_drop_counts(out, operator, &sample.drops);
}

fn push_read_totals(out: &mut Vec<MetricsSample>, operator: OperatorId, totals: &ReadTotals) {
	out.push(MetricsSample::counter(
		format!("flow_node::{operator}"),
		STATE_STORED_ROWS_READ,
		totals.stored_rows_read,
	));
	out.push(MetricsSample::counter(
		format!("flow_node::{operator}"),
		STATE_MEMORY_ROWS_READ,
		totals.memory_rows_read,
	));
	out.push(MetricsSample::counter(
		format!("flow_node::{operator}"),
		STATE_DEAD_ENTRIES_WALKED,
		totals.dead_entries_walked,
	));
	out.push(MetricsSample::counter(format!("flow_node::{operator}"), STATE_PAGE_REQUESTS, totals.page_requests));
}

fn push_drop_counts(out: &mut Vec<MetricsSample>, operator: OperatorId, drops: &DropCounts) {
	let counts = [
		(DROPPED_INSERTS_PAST_SEAL, drops.inserts_past_seal),
		(DROPPED_UPDATES_PAST_SEAL, drops.updates_past_seal),
		(DROPPED_REMOVES_PAST_SEAL, drops.removes_past_seal),
		(DROPPED_ROWS_IN_SEALED_WINDOWS, drops.rows_in_sealed_windows),
		(DROPPED_CHANGES_PAST_IMMUTABLE, drops.changes_past_immutable),
		(DROPPED_REFUSED_SESSION_ROWS, drops.refused_session_rows),
		(DROPPED_REMOVES_OF_FORGOTTEN_DISTINCT, drops.removes_of_forgotten_distinct),
	];
	for (metric, count) in counts {
		if let Some(count) = count {
			out.push(MetricsSample::counter(format!("flow_node::{operator}"), metric, count));
		}
	}
}

impl MetricsCollector for OperatorMetricsCollector {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		for (operator, sample) in self.registry.samples() {
			push_operator_samples(out, operator, &sample);
		}
		for (operator, totals) in self.registry.reads() {
			push_read_totals(out, operator, &totals);
		}
	}
}

#[cfg(test)]
mod tests;
