// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::duration::Duration;

use super::*;
use crate::{
	category::{CATEGORY_COUNT, ProfilerCategory},
	intern::DimInterner,
	percentile::PercentileHistogram,
	record::{AggregateRecord, DIM_UNSET, MinimalSpanRecord, extras::Extras},
	scope::ScopeId,
	summary::CategorySummary,
};

fn empty_summary() -> ProfilerSummary {
	ProfilerSummary {
		scope_id: ScopeId(1),
		scope_name: "x",
		started_at_nanos: 0,
		total_duration: Duration::zero(),
		records: Vec::new(),
		per_category: [CategorySummary::default(); CATEGORY_COUNT],
		interner: None,
	}
}

fn summary_with(records: Vec<MinimalSpanRecord>, interner: Option<Arc<DimInterner>>) -> ProfilerSummary {
	ProfilerSummary::from_records(
		ScopeId(1),
		"chaindex.batch_commit",
		0,
		Duration::from_microseconds(12_345).unwrap(),
		records,
		interner,
	)
}

#[test]
fn empty_summary_renders_hot_empty() {
	let s = empty_summary();
	assert!(summary(&s, 5).ends_with(" hot=[]"));
}

#[test]
fn summary_resolves_labels_when_interner_present() {
	let interner = Arc::new(DimInterner::new());
	let type_idx = interner.intern("map");
	let id_idx = interner.intern("n1");

	let apply_rec = MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 500)
		.with_dimensions([type_idx, id_idx])
		.with_extras([10, 7, 50, 0]);
	let s = summary_with(vec![apply_rec], Some(Arc::clone(&interner)));

	let line = summary(&s, 5);
	assert!(line.contains("map@n1=500us/50lk/1c/10in/7out"), "got {}", line);
}

#[test]
fn summary_falls_back_to_placeholder_when_interner_missing() {
	let apply_rec = MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 500)
		.with_dimensions([42, 43])
		.with_extras([1, 1, 1, 0]);
	let s = summary_with(vec![apply_rec], None);

	let line = summary(&s, 5);
	assert!(line.contains("?@43=500us/1lk/1c/1in/1out"), "got {}", line);
}

#[test]
fn summary_separates_process_and_apply() {
	let process_rec = MinimalSpanRecord::new(ProfilerCategory::Flow, 200, 1000);
	let apply_rec = MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 400)
		.with_dimensions([1, 2])
		.with_extras([5, 3, 25, 0]);
	let s = summary_with(vec![process_rec, apply_rec], None);

	let line = summary(&s, 5);
	assert!(line.starts_with("tick(proc=1000us/1c, apply_sum=400us/1ops, lock_sum=25us)"), "got {}", line);
}

#[test]
fn summary_aggregates_repeated_apply_per_operator() {
	let interner = Arc::new(DimInterner::new());
	let t = interner.intern("filter");
	let i = interner.intern("n2");

	let recs = vec![
		MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 100)
			.with_dimensions([t, i])
			.with_extras([5, 3, 10, 0]),
		MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 200)
			.with_dimensions([t, i])
			.with_extras([7, 5, 15, 0]),
	];
	let s = summary_with(recs, Some(Arc::clone(&interner)));

	let line = summary(&s, 5);
	assert!(line.contains("filter@n2=300us/25lk/2c/12in/8out"), "got {}", line);
}

#[test]
fn summary_table_renders_multi_line_with_categories() {
	let interner = Arc::new(DimInterner::new());
	let map_t = interner.intern("map");
	let map_id = interner.intern("n1");
	let filter_t = interner.intern("filter");
	let filter_id = interner.intern("n2");

	let recs = vec![
		MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 5000)
			.with_dimensions([map_t, map_id])
			.with_extras([10, 7, 100, 0]),
		MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 3000)
			.with_dimensions([filter_t, filter_id])
			.with_extras([5, 3, 50, 0]),
		MinimalSpanRecord::new(ProfilerCategory::Storage, 200, 1500),
		MinimalSpanRecord::new(ProfilerCategory::Storage, 201, 600),
	];
	let s = summary_with(recs, Some(Arc::clone(&interner)));
	let table = summary_table(&s, 5);

	assert!(table.starts_with("profile scope=chaindex.batch_commit total="), "first line: {}", table);
	assert!(table.contains("Flow: 2 calls, apply="), "flow header missing: {}", table);
	assert!(table.contains("map@n1"), "map@n1 missing: {}", table);
	assert!(table.contains("filter@n2"), "filter@n2 missing: {}", table);
	assert!(table.contains("io=10->7"), "io rendering missing: {}", table);
	assert!(table.contains("Storage: 2 calls, total="), "storage header missing: {}", table);
	assert!(!table.contains('\u{2192}'), "unicode arrow leaked into ASCII output");
}

#[test]
fn summary_table_aligns_labels_within_category() {
	let interner = Arc::new(DimInterner::new());
	let short = interner.intern("a");
	let long = interner.intern("very_long_type");
	let short_id = interner.intern("1");
	let long_id = interner.intern("z");

	let recs = vec![
		MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 100)
			.with_dimensions([short, short_id])
			.with_extras([0, 0, 0, 0]),
		MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 200)
			.with_dimensions([long, long_id])
			.with_extras([0, 0, 0, 0]),
	];
	let s = summary_with(recs, Some(Arc::clone(&interner)));
	let table = summary_table(&s, 5);

	let lines: Vec<&str> = table.lines().collect();
	let short_line = lines.iter().find(|l| l.contains("a@1 ")).expect("short label line");
	let long_line = lines.iter().find(|l| l.contains("very_long_type@z")).expect("long label line");
	let short_apply_pos = short_line.find("apply=").unwrap();
	let long_apply_pos = long_line.find("apply=").unwrap();
	assert_eq!(short_apply_pos, long_apply_pos, "apply= columns are not aligned:\n{}\n{}", short_line, long_line);
}

#[test]
fn fmt_us_unit_promotion() {
	assert_eq!(fmt_us(0), "0us");
	assert_eq!(fmt_us(500), "500us");
	assert_eq!(fmt_us(1_500), "1.5ms");
	assert_eq!(fmt_us(12_345), "12.3ms");
	assert_eq!(fmt_us(1_500_000), "1.5s");
}

#[test]
fn aggregates_table_renders_per_category() {
	let records = vec![
		AggregateRecord {
			category: ProfilerCategory::Flow,
			span_name: "flow::engine::process_batch".to_string(),
			dimensions: Vec::new(),
			calls: 6,
			total_us: 1_000,
			self_us: 1_000,
			histogram: PercentileHistogram::new(),
			extras_sum: [0; Extras::MAX.count()],
		},
		AggregateRecord {
			category: ProfilerCategory::Flow,
			span_name: "flow::engine::apply".to_string(),
			dimensions: vec!["map".to_string(), "n1".to_string()],
			calls: 3,
			total_us: 5_000,
			self_us: 5_000,
			histogram: PercentileHistogram::new(),
			extras_sum: [0; Extras::MAX.count()],
		},
		AggregateRecord {
			category: ProfilerCategory::Flow,
			span_name: "flow::engine::apply".to_string(),
			dimensions: vec!["filter".to_string(), "n2".to_string()],
			calls: 2,
			total_us: 3_000,
			self_us: 3_000,
			histogram: PercentileHistogram::new(),
			extras_sum: [0; Extras::MAX.count()],
		},
		AggregateRecord {
			category: ProfilerCategory::Storage,
			span_name: "store::multi::write".to_string(),
			dimensions: Vec::new(),
			calls: 30,
			total_us: 1_500,
			self_us: 1_500,
			histogram: PercentileHistogram::new(),
			extras_sum: [0; Extras::MAX.count()],
		},
	];
	let table = aggregates_table(&records, 10);
	assert!(table.starts_with("profile (accumulator) 4 records, 41 calls, self="));
	assert!(table.contains("Flow: 3 records, 11 calls, self="));
	assert!(table.contains("flow::engine::apply [2 ops, total="));
	assert!(table.contains("\n      map@n1  "), "expected nested map@n1 row, got:\n{}", table);
	assert!(table.contains("\n      filter@n2  "), "expected nested filter@n2 row, got:\n{}", table);
	assert!(table.contains("\n    flow::engine::process_batch  total="));
	assert!(table.contains("Storage: 1 records, 30 calls, self="));
	assert!(table.contains("\n    store::multi::write  total="));
}

#[test]
fn aggregates_table_groups_flow_apply_by_operator() {
	let mk = |op: &str, total: u64| AggregateRecord {
		category: ProfilerCategory::Flow,
		span_name: "flow::engine::apply".to_string(),
		dimensions: vec![op.to_string()],
		calls: 1,
		total_us: total,
		self_us: total,
		histogram: PercentileHistogram::new(),
		extras_sum: [0; Extras::MAX.count()],
	};
	let records = vec![mk("op_a", 4_000), mk("op_b", 3_000), mk("op_c", 2_000), mk("op_d", 1_000)];
	let table = aggregates_table(&records, 2);
	assert!(table.contains("flow::engine::apply [4 ops, total="));
	assert!(table.contains("\n      op_a  "));
	assert!(table.contains("\n      op_b  "));
	assert!(!table.contains("\n      op_c  "), "op_c should be truncated by top_n=2: {}", table);
	assert!(!table.contains("\n      op_d  "), "op_d should be truncated by top_n=2: {}", table);
}

#[test]
fn an_inline_row_reports_self_apart_from_its_inclusive_total() {
	let record = AggregateRecord {
		category: ProfilerCategory::Flow,
		span_name: "flow::state::range_limited".to_string(),
		dimensions: Vec::new(),
		calls: 1,
		total_us: 1_000,
		self_us: 200,
		histogram: PercentileHistogram::new(),
		extras_sum: [0; Extras::MAX.count()],
	};

	let table = aggregates_table(&[record], 10);

	assert!(
		table.contains("flow::state::range_limited  total=1.0ms self=200us"),
		"an inline row must carry its own self time beside the inclusive total:\n{}",
		table
	);
}

#[test]
fn a_dimensioned_group_reports_self_per_row_and_in_its_header() {
	let mk = |op: &str, total_us: u64, self_us: u64| AggregateRecord {
		category: ProfilerCategory::Flow,
		span_name: "flow::engine::apply".to_string(),
		dimensions: vec![op.to_string()],
		calls: 1,
		total_us,
		self_us,
		histogram: PercentileHistogram::new(),
		extras_sum: [0; Extras::MAX.count()],
	};

	let table = aggregates_table(&[mk("op_a", 4_000, 1_000), mk("op_b", 3_000, 500)], 10);

	assert!(
		table.contains("flow::engine::apply [2 ops, total=7.0ms, self=1.5ms, calls=2]"),
		"the group header must sum self across its rows:\n{}",
		table
	);
	assert!(table.contains("op_a  total=4.0ms self=1.0ms"), "op_a row lost its self time:\n{}", table);
	assert!(table.contains("op_b  total=3.0ms self=500us"), "op_b row lost its self time:\n{}", table);
}

#[test]
fn a_category_total_counts_each_span_once_across_nesting() {
	let parent = AggregateRecord {
		category: ProfilerCategory::Flow,
		span_name: "flow::operator::join::insert".to_string(),
		dimensions: Vec::new(),
		calls: 1,
		total_us: 1_000,
		self_us: 200,
		histogram: PercentileHistogram::new(),
		extras_sum: [0; Extras::MAX.count()],
	};
	let child = AggregateRecord {
		span_name: "flow::operator::join::store::put_row".to_string(),
		total_us: 800,
		self_us: 800,
		..parent.clone()
	};

	let table = aggregates_table(&[parent, child], 10);

	assert!(
		table.contains("Flow: 2 records, 2 calls, self=1.0ms"),
		"the category must report 200us of parent work plus 800us of child work, not 1.8ms:\n{}",
		table
	);
	assert!(
		table.contains("flow::operator::join::insert  total=1.0ms"),
		"per-span rows stay inclusive so the nesting is still readable:\n{}",
		table
	);
}

#[test]
fn aggregates_table_single_no_dim_record_renders_inline() {
	let records = vec![AggregateRecord {
		category: ProfilerCategory::Flow,
		span_name: "flow::engine::process_batch".to_string(),
		dimensions: Vec::new(),
		calls: 5,
		total_us: 800,
		self_us: 800,
		histogram: PercentileHistogram::new(),
		extras_sum: [0; Extras::MAX.count()],
	}];
	let table = aggregates_table(&records, 10);
	assert!(!table.contains("[1 ops"), "single no-dim record must render inline, got:\n{}", table);
	assert!(table.contains("\n    flow::engine::process_batch  total="));
}

#[test]
fn aggregates_table_handles_empty() {
	let table = aggregates_table(&[], 10);
	assert!(table.contains("empty"));
}

#[test]
fn summary_table_skips_empty_categories() {
	let recs = vec![MinimalSpanRecord::new(ProfilerCategory::Flow, 100, 0).with_dimensions([DIM_UNSET, DIM_UNSET])];
	let s = summary_with(recs, None);
	let table = summary_table(&s, 5);
	assert!(table.contains("Flow:"));
	assert!(!table.contains("Query:"));
	assert!(!table.contains("Storage:"));
}
