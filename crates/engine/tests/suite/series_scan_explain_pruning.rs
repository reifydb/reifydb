// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::params::Params;

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: uint64, v: int32, w: float64 } WITH { key: ts }");
	t
}

#[test]
fn a_series_scan_without_pruning_shows_only_its_name() {
	// Extra text on an unpruned scan would claim pruning that never happens.
	let t = engine();
	assert_eq!(series_scan_detail(&t, "from test::s"), "test::s");
}

#[test]
fn a_series_scan_shows_its_key_range_as_inclusive_start_and_exclusive_end() {
	// The scan drops key >= end, so showing the end as inclusive would misstate which rows are read.
	let t = engine();
	assert_eq!(
		series_scan_detail(&t, "from test::s filter {ts >= 5 and ts < 9}"),
		"test::s key=[>= 5, < 9] bounds=[ts >= 5, ts < 9]"
	);
	assert_eq!(series_scan_detail(&t, "from test::s filter {ts >= 5}"), "test::s key=[>= 5] bounds=[ts >= 5]");
	assert_eq!(series_scan_detail(&t, "from test::s filter {ts < 9}"), "test::s key=[< 9] bounds=[ts < 9]");
	assert_eq!(series_scan_detail(&t, "from test::s filter {ts <= 8}"), "test::s key=[< 9] bounds=[ts <= 8]");
}

#[test]
fn a_series_scan_shows_key_range_and_constant_column_bounds_together() {
	// Every pruning input must show on the scan, or a lost bound is invisible in the plan.
	let t = engine();
	assert_eq!(
		series_scan_detail(&t, "from test::s filter {ts >= 5 and ts < 9 and v > 3 and 2.5 >= w}"),
		"test::s key=[>= 5, < 9] bounds=[ts >= 5, ts < 9, v > 3, w <= 2.5]"
	);
	assert_eq!(series_scan_detail(&t, "from test::s filter {v == 7}"), "test::s bounds=[v = 7]");
}

#[test]
fn a_series_scan_shows_a_variable_column_bound_by_its_name() {
	// A variable bound is resolved at run time, so the plan must name it rather than show a value.
	let t = engine();
	assert_eq!(series_scan_detail(&t, "from test::s filter {v >= $1}"), "test::s bounds=[v >= $1]");
}

fn series_scan_detail(t: &TestEngine, rql: &str) -> String {
	let result = t.inner().query_as(TestEngine::identity(), &format!("CALL rql::explain(\"{rql}\")"), Params::None);
	assert!(result.error.is_none(), "{:?}", result.error);
	let result_set = result.result_sets.last().expect("a result set");
	let columns = typed_columns(&result_set.layout, &result_set.rows);
	let (_, _, kind) = columns.iter().find(|(column, _, _)| column == "kind").expect("column kind");
	let (_, _, detail) = columns.iter().find(|(column, _, _)| column == "detail").expect("column detail");
	let scans = (0..kind.len()).filter(|&i| kind[i].to_string() == "SeriesScan").collect::<Vec<_>>();
	assert_eq!(scans.len(), 1, "{rql}");
	detail[scans[0]].to_string()
}
