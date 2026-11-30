// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_runtime::{context::clock::Clock, sync::mutex::Mutex as StdMutex};
use tracing::{debug_span, subscriber::with_default, trace_span};
use tracing_subscriber::{Registry, layer::SubscriberExt};

use super::*;
use crate::{
	category::ProfilerLevel, record::DIM_UNSET, scope::ProfilerScope, sink::ProfilerSink, summary::ProfilerSummary,
};

#[derive(Default)]
struct RecordingSink {
	records: StdMutex<Vec<MinimalSpanRecord>>,
	summaries: StdMutex<Vec<ProfilerSummary>>,
}

impl ProfilerSink for RecordingSink {
	fn on_span_record(&self, record: &MinimalSpanRecord) {
		self.records.lock().push(*record);
	}
	fn on_scope_closed(&self, summary: &ProfilerSummary) {
		self.summaries.lock().push(summary.clone());
	}
	fn on_scope_batch(&self, summary: &ProfilerSummary) {
		self.summaries.lock().push(summary.clone());
	}
}

fn build_layer(sink: Arc<dyn ProfilerSink>, categories: CategorySet) -> (ProfilerLayer, Arc<DimInterner>) {
	let interner = Arc::new(DimInterner::new());
	(ProfilerLayer::new(sink, categories, interner.clone(), Clock::Real), interner)
}

#[test]
fn out_of_scope_span_captured_via_ambient_scope() {
	let sink: Arc<RecordingSink> = Arc::new(RecordingSink::default());
	let (layer, _interner) = build_layer(sink.clone(), CategorySet::all());
	let subscriber = Registry::default().with(layer);
	with_default(subscriber, || {
		let span = debug_span!("flow::engine::apply", node_id = "n1", node_type = "map");
		let _g = span.enter();
	});
	let recs = sink.records.lock();
	assert_eq!(recs.len(), 1, "ambient scope must capture unscoped tracked spans for always-on profiling");
}

#[test]
fn admits_at_or_below_category_level() {
	let sink: Arc<RecordingSink> = Arc::new(RecordingSink::default());
	let categories = CategorySet::empty().with_level(ProfilerCategory::Flow, ProfilerLevel::Debug);
	let (layer, _interner) = build_layer(sink.clone(), categories);
	let subscriber = Registry::default().with(layer);

	with_default(subscriber, || {
		let handle = ProfilerScope::start_with_sink("scope", sink.clone(), Clock::Real);
		handle.run_sync(|| {
			let trace_span = trace_span!("flow::engine::apply", node_id = "n", node_type = "trace_op");
			let _g1 = trace_span.enter();
			let debug_span = debug_span!("flow::engine::process_batch", batch_size = 1u64);
			let _g2 = debug_span.enter();
		});
		let _ = handle.finish();
	});

	let recs = sink.records.lock();
	assert_eq!(
		recs.len(),
		1,
		"DEBUG-level filter must admit process_batch (debug) but reject apply (trace), got: {:?}",
		recs
	);
}

#[test]
fn disabled_category_short_circuits() {
	let sink: Arc<RecordingSink> = Arc::new(RecordingSink::default());
	let (layer, _interner) = build_layer(sink.clone(), CategorySet::empty().with(ProfilerCategory::Query));
	let subscriber = Registry::default().with(layer);
	with_default(subscriber, || {
		let handle = ProfilerScope::start_with_sink("scope", sink.clone(), Clock::Real);
		handle.run_sync(|| {
			let _ = trace_span!("flow::engine::apply", node_id = "n", node_type = "m");
		});
		let _ = handle.finish();
	});
	assert!(sink.records.lock().is_empty());
}

#[test]
fn flow_apply_captures_fields_and_interns_dims() {
	let sink: Arc<RecordingSink> = Arc::new(RecordingSink::default());
	let (layer, _interner) = build_layer(sink.clone(), CategorySet::all());
	let subscriber = Registry::default().with(layer);
	with_default(subscriber, || {
		let handle = ProfilerScope::start_with_sink("scope", sink.clone(), Clock::Real);
		handle.run_sync(|| {
			let span = trace_span!(
				"flow::engine::apply",
				node_id = "n1",
				node_type = "map",
				input_rows = 10u64,
				output_rows = 5u64,
				apply_time_us = 200u64,
				lock_wait_us = 3u64,
			);
			let _g = span.enter();
		});
		let _summary = handle.finish();
	});
	let recs = sink.records.lock();
	assert_eq!(recs.len(), 1);
	let rec = recs[0];
	assert_eq!(rec.category(), ProfilerCategory::Flow);
	assert_eq!(rec.duration_us, 200);
	assert_eq!(rec.extras[0], 10);
	assert_eq!(rec.extras[1], 5);
	assert_eq!(rec.extras[2], 3);
}

#[test]
fn state_range_interns_its_site_without_borrowing_the_apply_duration_override() {
	let sink: Arc<RecordingSink> = Arc::new(RecordingSink::default());
	let (layer, interner) = build_layer(sink.clone(), CategorySet::all());
	let subscriber = Registry::default().with(layer);
	with_default(subscriber, || {
		let handle = ProfilerScope::start_with_sink("scope", sink.clone(), Clock::Real);
		handle.run_sync(|| {
			let span = trace_span!(
				"flow::state::range_limited",
				operator_id = 7u64,
				site = "timer::hydrate_probe"
			);
			let _g = span.enter();
		});
		let _summary = handle.finish();
	});
	let recs = sink.records.lock();
	assert_eq!(recs.len(), 1);
	let rec = recs[0];
	assert_eq!(rec.category(), ProfilerCategory::Flow);
	assert_eq!(
		interner.resolve(rec.dim_indices[0]).as_deref(),
		Some("timer::hydrate_probe"),
		"the call site must be interned into dim 0 so the profile table can split by it"
	);
	assert_ne!(
		rec.dim_indices[0], DIM_UNSET,
		"an unset dim would render as <no-dims> and merge every call site into one row"
	);
	assert_eq!(
		interner.resolve(rec.dim_indices[1]).as_deref(),
		Some("op7"),
		"the operator must occupy dim 1 so one hot wheel cannot hide inside a site-wide average"
	);
}

#[test]
fn state_range_carries_its_physical_row_counts_into_extras() {
	let sink: Arc<RecordingSink> = Arc::new(RecordingSink::default());
	let (layer, _interner) = build_layer(sink.clone(), CategorySet::all());
	let subscriber = Registry::default().with(layer);
	with_default(subscriber, || {
		let handle = ProfilerScope::start_with_sink("scope", sink.clone(), Clock::Real);
		handle.run_sync(|| {
			let span = trace_span!(
				"flow::state::range_limited",
				operator_id = 7u64,
				site = "timer::hydrate_probe",
				rows_read = 431u64,
				rows_tombstoned = 430u64
			);
			let _g = span.enter();
		});
		let _summary = handle.finish();
	});
	let recs = sink.records.lock();
	assert_eq!(recs.len(), 1);
	let rec = recs[0];
	assert_eq!(rec.extras[0], 431, "rows fetched from storage must reach extras[0]");
	assert_eq!(rec.extras[1], 430, "of which tombstones must reach extras[1]");
}

#[test]
fn ancestor_walk_inherits_scope_across_spans() {
	let sink: Arc<RecordingSink> = Arc::new(RecordingSink::default());
	let (layer, _interner) = build_layer(sink.clone(), CategorySet::all());
	let subscriber = Registry::default().with(layer);
	with_default(subscriber, || {
		let handle = ProfilerScope::start_with_sink("scope", sink.clone(), Clock::Real);
		handle.run_sync(|| {
			let outer = debug_span!("flow::engine::process_batch", batch_size = 3u64);
			let _g = outer.enter();
			let inner = trace_span!("flow::engine::apply", node_id = "n", node_type = "filter");
			let _g2 = inner.enter();
		});
		let _ = handle.finish();
	});
	let recs = sink.records.lock();
	assert_eq!(recs.len(), 2);
}
