// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::size_of;

use super::*;
use crate::category::ALL_CATEGORIES;

#[test]
fn minimal_span_record_size_is_64_bytes() {
	assert_eq!(size_of::<MinimalSpanRecord>(), 64);
}

#[test]
fn aggregate_fold_tracks_calls_and_distribution() {
	let mut agg = AggregateRecord {
		category: ProfilerCategory::Flow,
		span_name: "flow::engine::apply".to_string(),
		dimensions: vec!["map".to_string(), "n1".to_string()],
		calls: 0,
		total_us: 0,
		self_us: 0,
		histogram: PercentileHistogram::new(),
		extras_sum: [0; Extras::MAX.count()],
	};
	agg.fold(100, 60, &[10, 20, 0, 0]);
	agg.fold(50, 50, &[5, 10, 0, 0]);
	agg.fold(200, 120, &[2, 4, 0, 0]);

	assert_eq!(agg.calls, 3);
	assert_eq!(agg.total_us, 350);
	assert_eq!(
		agg.self_us, 230,
		"self time accumulates apart from the inclusive total, so nesting cannot inflate it"
	);
	assert_eq!(agg.extras_sum, [17, 34, 0, 0]);
	assert_eq!(agg.histogram.total_count(), 3);
	let p = agg.histogram.percentiles();
	assert!(p.p50 <= p.p90, "p50 should not exceed p90");
	assert!(p.p90 <= p.p100, "p90 should not exceed p100");
}

#[test]
fn category_round_trip_through_record() {
	for cat in ALL_CATEGORIES {
		let rec = MinimalSpanRecord::new(cat, 42, 99);
		assert_eq!(rec.category(), cat);
	}
}
