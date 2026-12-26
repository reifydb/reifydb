// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

use reifydb_model::metrics::{collect::MetricsCollector, sample::MetricsSample};
use reifydb_value::byte_size::ByteSize;

use super::CommitQueue;

impl MetricsCollector for CommitQueue {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		let (bytes, entries) = {
			let inner = self.shared.inner.read();
			(inner.bytes, inner.entries.len() as u64)
		};
		let counter = |metric: &'static str, value: &AtomicU64| {
			MetricsSample::counter("commit_queue", metric, value.load(Ordering::Relaxed))
		};
		out.push(MetricsSample::heap("commit_queue", "bytes", ByteSize::from_bytes(bytes)));
		out.push(MetricsSample::count("commit_queue", "entries", entries));
		out.push(MetricsSample::count("commit_queue", "released_through", self.released_through().0));
		out.push(counter("published_entries", &self.shared.published_entries));
		out.push(counter("pull_hits", &self.shared.pull_hits));
		out.push(counter("pull_behinds", &self.shared.pull_behinds));
		out.push(counter("evicted_floor", &self.shared.evicted_floor));
		out.push(counter("evicted_ceiling", &self.shared.evicted_ceiling));
		out.push(counter("freed_off_thread", &self.shared.freed_off_thread));
		out.push(counter("over_soft_cap", &self.shared.over_soft_cap));
	}
}
