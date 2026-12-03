// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicUsize, Ordering};

use reifydb_runtime::context::clock::Clock;

use super::{batch_threshold::BatchThreshold, *};
use crate::{category::ProfilerCategory, record::MinimalSpanRecord};

#[test]
fn scope_id_monotonic() {
	let a = next_scope_id();
	let b = next_scope_id();
	assert!(b.0 > a.0);
}

#[test]
fn finish_drains_records_and_marks_closed() {
	let handle = ProfilerScope::start("test.scope", Clock::Real);
	let id = handle.id();
	let state = REGISTRY.get(id).expect("scope registered");
	state.push(MinimalSpanRecord::new(ProfilerCategory::Query, 1, 100));
	state.push(MinimalSpanRecord::new(ProfilerCategory::Query, 2, 200));

	let summary = handle.finish();
	assert_eq!(summary.records.len(), 2);
	assert_eq!(summary.category(ProfilerCategory::Query).calls, 2);
	assert!(REGISTRY.get(id).is_none());
}

#[test]
fn push_after_finish_is_ignored() {
	let handle = ProfilerScope::start("test.scope", Clock::Real);
	let state = REGISTRY.get(handle.id()).unwrap();
	let _ = handle.finish();
	state.push(MinimalSpanRecord::new(ProfilerCategory::Storage, 1, 50));
	assert!(state.records.lock().is_empty());
}

#[test]
fn batch_threshold_drains_via_sink() {
	#[derive(Default)]
	struct CountingSink {
		batches: AtomicUsize,
	}
	impl ProfilerSink for CountingSink {
		fn on_scope_closed(&self, _s: &ProfilerSummary) {}
		fn on_scope_batch(&self, _s: &ProfilerSummary) {
			self.batches.fetch_add(1, Ordering::Relaxed);
		}
	}
	let sink: Arc<CountingSink> = Arc::new(CountingSink::default());
	let handle = ProfilerScope::start_with_sink("test.scope", sink.clone(), Clock::Real);
	let state = REGISTRY.get(handle.id()).unwrap();
	for i in 0..BatchThreshold::DEFAULT.records() {
		state.push(MinimalSpanRecord::new(ProfilerCategory::Flow, i as u64, 10));
	}
	assert_eq!(sink.batches.load(Ordering::Relaxed), 1);
	assert!(state.records.lock().is_empty());
	let _ = handle.finish();
}

#[tokio::test]
async fn run_sets_active_scope() {
	let handle = ProfilerScope::start("async.scope", Clock::Real);
	let id = handle.id();
	let observed: ScopeId = handle.run(async move { active_scope().unwrap() }).await;
	assert_eq!(observed, id);
	let _ = handle.finish();
}

#[test]
fn run_sync_sets_active_scope() {
	let handle = ProfilerScope::start("sync.scope", Clock::Real);
	let id = handle.id();
	let observed = handle.run_sync(active_scope);
	assert_eq!(observed, Some(id));
	let _ = handle.finish();
}
