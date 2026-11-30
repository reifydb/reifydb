// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_profiler::category::ALL_CATEGORIES;

use super::*;

#[test]
fn each_category_has_distinct_histogram() {
	let instruments = ProfilerInstruments::new();
	let names: Vec<&str> = ALL_CATEGORIES.iter().map(|c| instruments.histogram_for(*c).name).collect();
	let mut unique = names.clone();
	unique.sort();
	unique.dedup();
	assert_eq!(unique.len(), names.len());
}

#[test]
fn register_into_exports_every_instrument_exactly_once() {
	let instruments = ProfilerInstruments::new();
	let registry = MetricsRegistry::new();
	instruments.register_into(&registry);
	let samples = registry.read_reporters();
	assert_eq!(samples.len(), ALL_CATEGORIES.len() * 5 + 3);
}

#[test]
fn two_instances_do_not_share_state() {
	let a = ProfilerInstruments::new();
	let b = ProfilerInstruments::new();
	a.histogram_for(ProfilerCategory::Query).observe(100.0);
	assert_eq!(a.histogram_for(ProfilerCategory::Query).count(), 1);
	assert_eq!(b.histogram_for(ProfilerCategory::Query).count(), 0);
}
