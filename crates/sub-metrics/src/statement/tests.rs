// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn micros(n: u64) -> Duration {
	Duration::from_micros_infallible(n)
}

#[test]
fn new_stats_defaults() {
	let s = StatementMetricsAggregate::new("SELECT 1".into());
	assert_eq!(s.calls(), 0);
	assert_eq!(s.total_duration(), Duration::zero());
	assert_eq!(s.duration_max(), Duration::zero());
	assert_eq!(s.errors(), 0);
	assert_eq!(s.normalized_rql(), "SELECT 1");
}

#[test]
fn record_updates_all_fields() {
	let s = StatementMetricsAggregate::new("q".into());
	s.record(micros(100), micros(50), 10, true);
	assert_eq!(s.calls(), 1);
	assert_eq!(s.total_duration(), micros(100));
	assert_eq!(s.total_compute(), micros(50));
	assert_eq!(s.total_rows(), 10);
	assert_eq!(s.duration_max(), micros(100));
	assert_eq!(s.errors(), 0);
}

#[test]
fn duration_min_max_tracking() {
	let s = StatementMetricsAggregate::new("q".into());
	s.record(micros(100), Duration::zero(), 0, true);
	s.record(micros(50), Duration::zero(), 0, true);
	s.record(micros(200), Duration::zero(), 0, true);
	assert_eq!(s.duration_max(), micros(200));
}

#[test]
fn error_counting() {
	let s = StatementMetricsAggregate::new("q".into());
	s.record(micros(10), Duration::zero(), 0, true);
	s.record(micros(10), Duration::zero(), 0, false);
	s.record(micros(10), Duration::zero(), 0, false);
	assert_eq!(s.calls(), 3);
	assert_eq!(s.errors(), 2);
}

#[test]
fn mean_duration() {
	let s = StatementMetricsAggregate::new("q".into());
	s.record(micros(100), Duration::zero(), 0, true);
	s.record(micros(200), Duration::zero(), 0, true);
	assert_eq!(s.mean_duration(), micros(150));
}

#[test]
fn mean_duration_zero_calls() {
	let s = StatementMetricsAggregate::new("q".into());
	assert_eq!(s.mean_duration(), Duration::zero());
}
