// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_model::{
	interface::catalog::flow::OperatorId,
	metrics::{
		collect::MetricsCollector,
		heap::{DropCounts, OperatorSample, StateMemory},
	},
};
use reifydb_value::{byte_size::ByteSize, count::Count};

use super::{OperatorMetricsCollector, OperatorMetricsRegistry, ReadTotals};

fn reads(stored_rows_read: u64, dead_entries_walked: u64, page_requests: u64) -> ReadTotals {
	ReadTotals {
		stored_rows_read,
		memory_rows_read: 0,
		dead_entries_walked,
		page_requests,
	}
}

#[test]
fn reads_handed_over_twice_add_up_per_operator() {
	let registry = OperatorMetricsRegistry::new();
	registry.add_reads(HashMap::from([(OperatorId(4), reads(10, 2, 1)), (OperatorId(2), reads(1, 0, 1))]));
	registry.add_reads(HashMap::from([(OperatorId(4), reads(5, 3, 2))]));

	assert_eq!(registry.reads(), vec![(OperatorId(2), reads(1, 0, 1)), (OperatorId(4), reads(15, 5, 3))]);
}

#[test]
fn unregister_removes_a_stopped_operators_read_totals() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(OperatorId(1), memory_sample(3, 300));
	registry.add_reads(HashMap::from([(OperatorId(1), reads(9, 9, 9)), (OperatorId(2), reads(1, 1, 1))]));
	registry.unregister(OperatorId(1));

	assert_eq!(registry.reads(), vec![(OperatorId(2), reads(1, 1, 1))]);
	assert_eq!(registry.samples(), vec![]);
}

#[test]
fn collector_emits_the_four_read_counters_per_flow_node() {
	let registry = OperatorMetricsRegistry::new();
	registry.add_reads(HashMap::from([(
		OperatorId(7),
		ReadTotals {
			memory_rows_read: 20,
			..reads(40, 30, 2)
		},
	)]));

	let mut out = Vec::new();
	OperatorMetricsCollector::new(registry).collect(&mut out);

	let emitted: Vec<(&str, &str, f64)> =
		out.iter().map(|sample| (&*sample.scope, sample.metric, sample.reading.as_f64())).collect();
	assert_eq!(
		emitted,
		vec![
			("flow_node::7", "state_stored_rows_read", 40.0),
			("flow_node::7", "state_memory_rows_read", 20.0),
			("flow_node::7", "state_dead_entries_walked", 30.0),
			("flow_node::7", "state_page_requests", 2.0),
		]
	);
}

fn memory_sample(entries: u64, bytes: u64) -> OperatorSample {
	OperatorSample::with_memory(StateMemory::new(Count::new(entries), ByteSize::from_bytes(bytes)))
}

#[test]
fn snapshot_returns_recorded_samples_sorted_by_node() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(OperatorId(2), memory_sample(7, 700));
	registry.record_sample(OperatorId(1), memory_sample(3, 300));

	assert_eq!(
		registry.samples(),
		vec![(OperatorId(1), memory_sample(3, 300)), (OperatorId(2), memory_sample(7, 700))],
		"snapshot must be ordered by operator so the metric log is stable across runs"
	);
}

#[test]
fn record_overwrites_the_previous_sample_for_a_node() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(OperatorId(5), memory_sample(1, 10));
	registry.record_sample(OperatorId(5), memory_sample(2, 20));

	assert_eq!(
		registry.samples(),
		vec![(OperatorId(5), memory_sample(2, 20))],
		"a fresh sample must supersede the stale one, not accumulate"
	);
}

#[test]
fn unregister_removes_a_stopped_operators_sample() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(OperatorId(1), memory_sample(3, 300));
	registry.record_sample(OperatorId(2), memory_sample(7, 700));
	registry.unregister(OperatorId(2));

	assert_eq!(
		registry.samples(),
		vec![(OperatorId(1), memory_sample(3, 300))],
		"a forgotten operator must vanish so a stopped flow stops reporting stale memory"
	);
}

#[test]
fn a_clone_shares_the_same_backing_map() {
	let registry = OperatorMetricsRegistry::new();
	let clone = registry.clone();
	clone.record_sample(OperatorId(9), memory_sample(1, 1));

	assert_eq!(
		registry.samples().len(),
		1,
		"a clone must observe records made through the other handle (shared Arc backing)"
	);
}

#[test]
fn collector_emits_entries_and_bytes_per_flow_node() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(OperatorId(7), memory_sample(4, 4096));

	let collector = OperatorMetricsCollector::new(registry);
	let mut out = Vec::new();
	collector.collect(&mut out);

	assert_eq!(out.len(), 2, "a memory sample must produce exactly the entries and bytes metrics");
	assert_eq!(out[0].scope, "flow_node::7");
	assert_eq!(out[0].metric, "state_entries");
	assert_eq!(out[0].reading.as_f64(), 4.0);
	assert_eq!(out[0].reading.unit(), "count");
	assert_eq!(out[1].scope, "flow_node::7");
	assert_eq!(out[1].metric, "state_resident_bytes");
	assert_eq!(out[1].reading.as_f64(), 4096.0);
	assert_eq!(out[1].reading.unit(), "bytes");
	assert_eq!(
		out[1].reading.heap_bytes(),
		None,
		"per-operator state must not read as heap: the budget collector's operator_state cached_bytes \
		 is the single heap emitter, and a second one would double-count the same bytes in the \
		 named-bytes reconciliation"
	);
}

#[test]
fn collector_skips_a_sample_with_no_memory() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(OperatorId(7), OperatorSample::default());

	let collector = OperatorMetricsCollector::new(registry);
	let mut out = Vec::new();
	collector.collect(&mut out);

	assert!(out.is_empty(), "a sample carrying no memory must not emit phantom zero rows");
}

#[test]
fn a_drop_count_reaches_metrics_under_its_reason_name() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(
		OperatorId(9),
		OperatorSample::default().with_drops(DropCounts {
			inserts_past_seal: Some(1),
			updates_past_seal: Some(2),
			removes_past_seal: Some(3),
			rows_in_sealed_windows: Some(4),
			changes_past_immutable: Some(5),
			refused_session_rows: Some(6),
			removes_of_forgotten_distinct: Some(7),
		}),
	);

	let mut out = Vec::new();
	OperatorMetricsCollector::new(registry).collect(&mut out);

	let emitted: Vec<(&str, &str, f64)> =
		out.iter().map(|sample| (&*sample.scope, sample.metric, sample.reading.as_f64())).collect();
	assert_eq!(
		emitted,
		vec![
			("flow_node::9", "dropped_inserts_past_seal", 1.0),
			("flow_node::9", "dropped_updates_past_seal", 2.0),
			("flow_node::9", "dropped_removes_past_seal", 3.0),
			("flow_node::9", "dropped_rows_in_sealed_windows", 4.0),
			("flow_node::9", "dropped_changes_past_immutable", 5.0),
			("flow_node::9", "dropped_refused_session_rows", 6.0),
			("flow_node::9", "dropped_removes_of_forgotten_distinct", 7.0),
		]
	);
}

#[test]
fn a_reason_the_operator_does_not_have_emits_no_metric() {
	let registry = OperatorMetricsRegistry::new();
	registry.record_sample(
		OperatorId(9),
		OperatorSample::default().with_drops(DropCounts {
			inserts_past_seal: Some(0),
			..DropCounts::default()
		}),
	);

	let mut out = Vec::new();
	OperatorMetricsCollector::new(registry).collect(&mut out);

	let emitted: Vec<(&str, f64)> = out.iter().map(|sample| (sample.metric, sample.reading.as_f64())).collect();
	assert_eq!(emitted, vec![("dropped_inserts_past_seal", 0.0)]);
}

#[test]
fn collector_emits_row_number_cache_after_window_state() {
	let registry = OperatorMetricsRegistry::new();
	let sample = OperatorSample {
		row_number_cache: Some(StateMemory::new(Count::new(9), ByteSize::from_bytes(900))),
		..OperatorSample::with_memory(StateMemory::new(Count::new(4), ByteSize::from_bytes(4096)))
	};
	registry.record_sample(OperatorId(7), sample);

	let collector = OperatorMetricsCollector::new(registry);
	let mut out = Vec::new();
	collector.collect(&mut out);

	assert_eq!(out.len(), 4, "both the window-state pair and the row-number-cache pair must emit");
	assert_eq!(out[2].metric, "row_number_cache_entries");
	assert_eq!(out[2].reading.as_f64(), 9.0);
	assert_eq!(out[2].reading.unit(), "count");
	assert_eq!(out[3].metric, "row_number_cache_bytes");
	assert_eq!(
		out[3].reading.heap_bytes(),
		Some(900),
		"the row-number cache is owned heap and must participate in the named-bytes reconciliation"
	);
}

#[test]
fn collector_emits_row_number_cache_without_window_state() {
	let registry = OperatorMetricsRegistry::new();
	let sample = OperatorSample {
		row_number_cache: Some(StateMemory::new(Count::new(2), ByteSize::from_bytes(64))),
		..OperatorSample::default()
	};
	registry.record_sample(OperatorId(3), sample);

	let collector = OperatorMetricsCollector::new(registry);
	let mut out = Vec::new();
	collector.collect(&mut out);

	assert_eq!(out.len(), 2, "a row-number cache with no window state still emits its own pair");
	assert_eq!(out[0].metric, "row_number_cache_entries");
	assert_eq!(out[0].reading.as_f64(), 2.0);
	assert_eq!(out[1].metric, "row_number_cache_bytes");
	assert_eq!(out[1].reading.heap_bytes(), Some(64));
}
