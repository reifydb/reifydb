// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_profiler::record::DIM_UNSET;

use super::*;

fn make_ident(category: ProfilerCategory, callsite: u64) -> SpanIdent {
	SpanIdent::new(category, callsite, [DIM_UNSET; 2])
}

#[test]
fn upsert_folds_repeats() {
	let interner = DimInterner::new();
	let mut acc = ProfilerAccumulator::new(8, Arc::new(ProfilerInstruments::new()));
	let ident = make_ident(ProfilerCategory::Query, 1);
	acc.upsert(ident, "vm::execute", 100, 100, &[0; Extras::MAX.count()], &interner);
	acc.upsert(ident, "vm::execute", 50, 50, &[0; Extras::MAX.count()], &interner);
	acc.upsert(ident, "vm::execute", 200, 200, &[0; Extras::MAX.count()], &interner);
	assert_eq!(acc.len(), 1);
	let rec = acc.records.get(&ident).unwrap();
	assert_eq!(rec.calls, 3);
	assert_eq!(rec.total_us, 350);
	assert_eq!(rec.histogram.total_count(), 3);
}

#[test]
fn capacity_cap_triggers_eviction() {
	let interner = DimInterner::new();
	let mut acc = ProfilerAccumulator::new(2, Arc::new(ProfilerInstruments::new()));
	for i in 1..=3 {
		let ident = make_ident(ProfilerCategory::Storage, i);
		acc.upsert(ident, "store::single::get", 10, 10, &[0; Extras::MAX.count()], &interner);
	}
	assert!(acc.len() <= 2);
}

#[test]
fn top_n_orders_by_total_us() {
	let interner = DimInterner::new();
	let mut acc = ProfilerAccumulator::new(8, Arc::new(ProfilerInstruments::new()));
	let a = make_ident(ProfilerCategory::Flow, 1);
	let b = make_ident(ProfilerCategory::Flow, 2);
	acc.upsert(a, "flow::engine::apply", 100, 100, &[0; Extras::MAX.count()], &interner);
	acc.upsert(a, "flow::engine::apply", 100, 100, &[0; Extras::MAX.count()], &interner);
	acc.upsert(b, "flow::engine::apply", 500, 500, &[0; Extras::MAX.count()], &interner);

	let top = acc.top_n(ProfilerCategory::Flow, 5);
	assert_eq!(top.len(), 2);
	assert_eq!(top[0].total_us, 500);
	assert_eq!(top[1].total_us, 200);
}
