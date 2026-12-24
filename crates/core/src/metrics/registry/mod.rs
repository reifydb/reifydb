// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::metrics::{collect::MetricsCollector, report::MetricsReporter, sample::MetricsSample};
use reifydb_runtime::sync::mutex::Mutex;

#[derive(Clone)]
pub struct MetricsRegistry {
	collectors: Arc<Mutex<Vec<Arc<dyn MetricsCollector>>>>,
	operator_collectors: Arc<Mutex<Vec<Arc<dyn MetricsCollector>>>>,
	reporters: Arc<Mutex<Vec<Arc<dyn MetricsReporter>>>>,
}

impl MetricsRegistry {
	pub fn new() -> Self {
		Self {
			collectors: Arc::new(Mutex::new(Vec::new())),
			operator_collectors: Arc::new(Mutex::new(Vec::new())),
			reporters: Arc::new(Mutex::new(Vec::new())),
		}
	}

	pub fn register_collector(&self, collector: Arc<dyn MetricsCollector>) {
		self.collectors.lock().push(collector);
	}

	pub fn register_collectors(&self, collectors: impl IntoIterator<Item = Arc<dyn MetricsCollector>>) {
		self.collectors.lock().extend(collectors);
	}

	pub fn register_operator_collector(&self, collector: Arc<dyn MetricsCollector>) {
		self.operator_collectors.lock().push(collector);
	}

	pub fn register_reporter(&self, reporter: Arc<dyn MetricsReporter>) {
		self.reporters.lock().push(reporter);
	}

	pub fn collect(&self) -> Vec<MetricsSample> {
		let collectors: Vec<Arc<dyn MetricsCollector>> = self.collectors.lock().clone();
		let mut out = Vec::new();
		for collector in &collectors {
			collector.collect(&mut out);
		}
		out
	}

	pub fn collect_operators(&self) -> Vec<MetricsSample> {
		let collectors: Vec<Arc<dyn MetricsCollector>> = self.operator_collectors.lock().clone();
		let mut out = Vec::new();
		for collector in &collectors {
			collector.collect(&mut out);
		}
		out
	}

	pub fn read_reporters(&self) -> Vec<MetricsSample> {
		let reporters: Vec<Arc<dyn MetricsReporter>> = self.reporters.lock().clone();
		let mut out = Vec::new();
		for reporter in &reporters {
			reporter.read(&mut out);
		}
		out
	}

	pub fn read_reporters_windowed(&self) -> Vec<MetricsSample> {
		let reporters: Vec<Arc<dyn MetricsReporter>> = self.reporters.lock().clone();
		let mut out = Vec::new();
		for reporter in &reporters {
			reporter.read_window(&mut out);
		}
		out
	}

	pub fn named_heap_bytes(&self) -> u64 {
		let memory: u64 = self.collect().iter().filter_map(|sample| sample.reading.heap_bytes()).sum();
		let operators: u64 =
			self.collect_operators().iter().filter_map(|sample| sample.reading.heap_bytes()).sum();
		memory + operators
	}
}

impl Default for MetricsRegistry {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
mod tests;
