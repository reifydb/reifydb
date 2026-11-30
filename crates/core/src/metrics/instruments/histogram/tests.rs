// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::metrics::sample::Reading;

static SIMPLE_BOUNDS: &[f64] = &[10.0, 20.0, 50.0, 100.0];

#[test]
fn empty_histogram() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);
	assert_eq!(h.count(), 0);
	assert_eq!(h.sum(), 0.0);
	let p = h.percentiles();
	assert_eq!(p.p50, 0.0);
	assert_eq!(p.p100, 0.0);
}

#[test]
fn single_observation() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);
	h.observe(15.0);
	assert_eq!(h.count(), 1);
	assert_eq!(h.sum(), 15.0);

	let p = h.percentiles();
	assert_eq!(p.p5, 20.0);
	assert_eq!(p.p100, 15.0);
}

#[test]
fn below_first_boundary() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);
	h.observe(5.0);
	assert_eq!(h.buckets[0].load(Ordering::Relaxed), 1);
	assert_eq!(h.percentiles().p50, 10.0);
}

#[test]
fn above_last_boundary() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);
	h.observe(200.0);
	assert_eq!(h.buckets.last().unwrap().load(Ordering::Relaxed), 1);
	assert_eq!(h.percentiles().p100, 200.0, "p100 must report the observed value, not the overflow bound");
}

#[test]
fn overflow_quantiles_export_window_max_not_infinity() {
	let h = Histogram::new("profiler.flow.duration_us", "h", ReadingKind::Duration, SIMPLE_BOUNDS);
	h.observe(200.0);
	let mut out = Vec::new();
	h.read_window(&mut out);
	assert_eq!(out[2].reading.as_f64(), 200.0, "p50 in the overflow bucket must report the window max");
	assert_eq!(out[4].reading.as_f64(), 200.0, "p100 in the overflow bucket must report the window max");
}

#[test]
fn exactly_on_boundary() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);

	h.observe(10.0);
	assert_eq!(h.buckets[0].load(Ordering::Relaxed), 1);
}

#[test]
fn sum_tracks_f64() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);
	h.observe(1.5);
	h.observe(2.5);
	h.observe(3.0);
	assert_eq!(h.sum(), 7.0);
	assert_eq!(h.count(), 3);
}

#[test]
fn percentiles_with_uniform_distribution() {
	static FINE: &[f64] = &[
		1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0, 18.0,
		19.0, 20.0, 21.0, 22.0, 23.0, 24.0, 25.0, 26.0, 27.0, 28.0, 29.0, 30.0, 31.0, 32.0, 33.0, 34.0, 35.0,
		36.0, 37.0, 38.0, 39.0, 40.0, 41.0, 42.0, 43.0, 44.0, 45.0, 46.0, 47.0, 48.0, 49.0, 50.0, 51.0, 52.0,
		53.0, 54.0, 55.0, 56.0, 57.0, 58.0, 59.0, 60.0, 61.0, 62.0, 63.0, 64.0, 65.0, 66.0, 67.0, 68.0, 69.0,
		70.0, 71.0, 72.0, 73.0, 74.0, 75.0, 76.0, 77.0, 78.0, 79.0, 80.0, 81.0, 82.0, 83.0, 84.0, 85.0, 86.0,
		87.0, 88.0, 89.0, 90.0, 91.0, 92.0, 93.0, 94.0, 95.0, 96.0, 97.0, 98.0, 99.0, 100.0,
	];
	let h = Histogram::new("t", "h", ReadingKind::Ratio, FINE);
	for i in 1..=100 {
		h.observe(i as f64 - 0.5);
	}
	let p = h.percentiles();
	assert_eq!(p.p50, 50.0);
	assert_eq!(p.p100, 99.5);
	assert_eq!(p.p5, 5.0);
	assert_eq!(p.p95, 95.0);
}

#[test]
fn all_in_one_bucket() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);
	for _ in 0..1000 {
		h.observe(15.0);
	}
	let p = h.percentiles();
	assert_eq!(p.p5, 20.0);
	assert_eq!(p.p50, 20.0);
	assert_eq!(p.p100, 15.0);
}

#[test]
fn window_percentiles_reset_on_take_while_cumulative_survive() {
	let h = Histogram::new("t", "h", ReadingKind::Ratio, SIMPLE_BOUNDS);
	h.observe(15.0);

	let window = h.take_window_percentiles();
	assert_eq!(window.p50, 20.0, "the first window must see the observation");

	let empty = h.take_window_percentiles();
	assert_eq!(empty.p50, 0.0, "a drained window must read empty until new observations arrive");

	assert_eq!(h.percentiles().p50, 20.0, "cumulative percentiles must survive the window drain");
	assert_eq!(h.count(), 1, "the cumulative count must survive the window drain");
}

#[test]
fn read_flattens_to_five_uniform_samples() {
	let h = Histogram::new("profiler.query.duration_us", "h", ReadingKind::Duration, SIMPLE_BOUNDS);
	h.observe(15.0);
	let mut out = Vec::new();
	h.read(&mut out);
	assert_eq!(out.len(), 5);
	let metrics: Vec<&str> = out.iter().map(|s| s.metric).collect();
	assert_eq!(metrics, vec!["count", "sum", "p50", "p95", "p100"]);
	assert!(out.iter().all(|s| s.scope == "profiler.query.duration_us"));
	assert_eq!(out[0].reading.as_f64(), 1.0, "count must be the observation count");
	assert!(
		matches!(out[2].reading, Reading::Duration(_)),
		"a Duration-kind histogram must export its quantiles as typed durations, got {:?}",
		out[2].reading
	);
	assert_eq!(out[2].reading.as_f64(), 20.0, "p50 resolves to the bucket upper bound in microseconds");
	assert_eq!(out[2].reading.unit(), "us");
}
