// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn empty_histogram_returns_zero_for_every_percentile() {
	let h = PercentileHistogram::new();
	assert!(h.is_empty());
	assert_eq!(h.percentile(0.50), 0);
	assert_eq!(h.percentile(0.99), 0);
}

#[test]
fn observe_increments_count() {
	let mut h = PercentileHistogram::new();
	h.observe(10);
	h.observe(20);
	h.observe(30);
	assert_eq!(h.total_count(), 3);
}

#[test]
fn percentile_brackets_observed_range() {
	let mut h = PercentileHistogram::new();
	for v in 1u32..=1000 {
		h.observe(v);
	}
	let p50 = h.percentile(0.50);
	let p99 = h.percentile(0.99);
	assert!((400..=600).contains(&p50), "p50={p50} should bracket the median ~500");
	assert!((900..=1010).contains(&p99), "p99={p99} should bracket ~990");
}

#[test]
fn percentile_does_not_exceed_max_observed() {
	let mut h = PercentileHistogram::new();
	for v in [51u32, 80, 120, 200, 419] {
		h.observe(v);
	}
	let observed_max = 419u32;
	let p99 = h.percentile(0.99);
	assert!(p99 <= observed_max, "p99={p99} exceeded observed max={observed_max}");
}

#[test]
fn merge_combines_counts() {
	let mut a = PercentileHistogram::new();
	a.observe(10);
	a.observe(20);
	let mut b = PercentileHistogram::new();
	b.observe(30);
	b.observe(40);
	a.merge(&b);
	assert_eq!(a.total_count(), 4);
}

#[test]
fn requested_percentiles_are_monotonic() {
	let mut h = PercentileHistogram::new();
	for v in [1u32, 5, 10, 20, 50, 100, 200, 500, 1000, 5000] {
		for _ in 0..50 {
			h.observe(v);
		}
	}
	let p = h.percentiles();
	assert!(p.p50 <= p.p75);
	assert!(p.p75 <= p.p90);
	assert!(p.p90 <= p.p95);
	assert!(p.p95 <= p.p98);
	assert!(p.p98 <= p.p100);
}

#[test]
fn percentile_clamps_p_to_valid_range() {
	let mut h = PercentileHistogram::new();
	h.observe(100);
	assert!(h.percentile(2.0) > 0);

	let _ = h.percentile(-1.0);
}
