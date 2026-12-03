// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicUsize, Ordering};

use reifydb_value::value::duration::Duration;

use super::*;
use crate::{
	category::CATEGORY_COUNT,
	record::extras::Extras,
	scope::ScopeId,
	summary::{CategorySummary, ProfilerSummary},
};

const _: [u8; Extras::MAX.count()] = [0; 4];

#[derive(Default)]
struct CountingSink {
	closed: AtomicUsize,
	batched: AtomicUsize,
}

impl ProfilerSink for CountingSink {
	fn on_scope_closed(&self, _summary: &ProfilerSummary) {
		self.closed.fetch_add(1, Ordering::Relaxed);
	}

	fn on_scope_batch(&self, _summary: &ProfilerSummary) {
		self.batched.fetch_add(1, Ordering::Relaxed);
	}
}

#[test]
fn noop_sink_compiles_and_runs() {
	let sink = noop_sink();
	let summary = ProfilerSummary {
		scope_id: ScopeId(0),
		scope_name: "test",
		started_at_nanos: 0,
		total_duration: Duration::zero(),
		records: Vec::new(),
		per_category: [CategorySummary::default(); CATEGORY_COUNT],
		interner: None,
	};
	sink.on_scope_closed(&summary);
	sink.on_scope_batch(&summary);
}

#[test]
fn counting_sink_observes_calls() {
	let sink = CountingSink::default();
	let summary = ProfilerSummary {
		scope_id: ScopeId(0),
		scope_name: "test",
		started_at_nanos: 0,
		total_duration: Duration::zero(),
		records: Vec::new(),
		per_category: [CategorySummary::default(); CATEGORY_COUNT],
		interner: None,
	};
	sink.on_scope_closed(&summary);
	sink.on_scope_closed(&summary);
	sink.on_scope_batch(&summary);
	assert_eq!(sink.closed.load(Ordering::Relaxed), 2);
	assert_eq!(sink.batched.load(Ordering::Relaxed), 1);
}
