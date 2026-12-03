// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::category::ALL_CATEGORIES;

#[test]
fn category_summary_fold_tracks_extremes() {
	let mut s = CategorySummary::default();
	s.fold(100, &[1, 2, 3, 4]);
	s.fold(50, &[1, 1, 1, 1]);
	s.fold(200, &[0, 0, 0, 0]);
	assert_eq!(s.calls, 3);
	assert_eq!(s.total_us, 350);
	assert_eq!(s.duration_min, Duration::from_micros_infallible(50));
	assert_eq!(s.duration_max, Duration::from_micros_infallible(200));
	assert_eq!(s.extras_sum, [2, 3, 4, 5]);
}

#[test]
fn summary_from_records_aggregates_per_category() {
	let records = vec![
		MinimalSpanRecord::new(ProfilerCategory::Flow, 1, 100).with_extras([10, 20, 0, 0]),
		MinimalSpanRecord::new(ProfilerCategory::Flow, 2, 50).with_extras([5, 10, 0, 0]),
		MinimalSpanRecord::new(ProfilerCategory::Query, 3, 30),
	];
	let summary = ProfilerSummary::from_records(
		ScopeId(7),
		"test",
		0,
		Duration::from_microseconds(1000).unwrap(),
		records,
		None,
	);
	assert_eq!(summary.category(ProfilerCategory::Flow).calls, 2);
	assert_eq!(summary.category(ProfilerCategory::Flow).total_us, 150);
	assert_eq!(summary.category(ProfilerCategory::Query).calls, 1);
	assert_eq!(summary.category(ProfilerCategory::Storage).calls, 0);
	assert_eq!(summary.total_calls(), 3);
}

#[test]
fn all_categories_addressable() {
	let mut per = [CategorySummary::default(); CATEGORY_COUNT];
	for c in ALL_CATEGORIES {
		per[c as usize].calls = c as u64;
	}
	for c in ALL_CATEGORIES {
		assert_eq!(per[c as usize].calls, c as u64);
	}
}
