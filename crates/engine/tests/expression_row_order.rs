// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::params::Params;

fn two_rows() -> TestEngine {
	// Row one fails only the cast and row two fails only the division, so the reported code names the row order.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, a: int32, s: utf8 }");
	t.command(r#"INSERT test::t [{ id: 1, a: 1, s: "x" }, { id: 2, a: 0, s: "2" }]"#);
	t
}

fn error_code(t: &TestEngine, rql: &str) -> String {
	// A query that succeeds must fail the test, otherwise a lost error reads as an empty code.
	let result = t.inner().query_as(TestEngine::identity(), rql, Params::None);
	result.error.unwrap_or_else(|| panic!("{rql} must fail")).diagnostic().code
}

#[test]
fn a_map_reports_the_error_of_the_first_failing_row_not_of_the_first_expression() {
	// Rows must run outermost, otherwise the division of row two wins over the cast of row one.
	let t = two_rows();
	let division = error_code(&t, "FROM test::t | sort { id: ASC } | map { p: 10 / a }");
	let cast = error_code(&t, "FROM test::t | sort { id: ASC } | map { q: cast(s, int32) }");
	assert_ne!(division, cast);

	let together = error_code(&t, "FROM test::t | sort { id: ASC } | map { p: 10 / a, q: cast(s, int32) }");

	assert_eq!(together, cast);
}

#[test]
fn a_patch_reports_the_error_of_the_first_failing_row_not_of_the_first_expression() {
	// Rows must run outermost, otherwise the division of row two wins over the cast of row one.
	let t = two_rows();
	let division = error_code(&t, "FROM test::t | sort { id: ASC } | patch { a: 10 / a }");
	let cast = error_code(&t, "FROM test::t | sort { id: ASC } | patch { id: cast(s, int32) }");
	assert_ne!(division, cast);

	let together = error_code(&t, "FROM test::t | sort { id: ASC } | patch { a: 10 / a, id: cast(s, int32) }");

	assert_eq!(together, cast);
}

#[test]
fn a_map_without_input_reports_the_error_of_its_first_expression() {
	// One row has one order, so the first expression must still fail first.
	let t = TestEngine::new();
	let division = error_code(&t, "map { p: 10 / 0 }");
	let cast = error_code(&t, "map { q: cast('x', int32) }");
	assert_ne!(division, cast);

	assert_eq!(error_code(&t, "map { p: 10 / 0, q: cast('x', int32) }"), division);
	assert_eq!(error_code(&t, "map { q: cast('x', int32), p: 10 / 0 }"), cast);
}

#[test]
fn a_scripted_compare_answers_through_the_resolved_tree() {
	// The VM compare must keep its answers, and a none operand must answer none, never false.
	let t = TestEngine::new();
	let result = t.inner().query_as(
		TestEngine::identity(),
		"LET $a = 2; LET $b = 3; LET $n = none; \
		 LET $lt = $a < $b; LET $ge = $a >= $b; LET $eq = $a == $a; LET $ne = $a != $a; LET $un = $n == $a; \
		 map { lt: $lt, ge: $ge, eq: $eq, ne: $ne, un: $un }",
		Params::None,
	);

	if let Some(err) = result.error {
		panic!("the compares must answer, got {:?}", err.diagnostic());
	}
	let frame = &result.frames[0];
	let values: Vec<String> = ["lt", "ge", "eq", "ne", "un"]
		.iter()
		.map(|name| frame_column(&frame, name).unwrap().expect("column").get_value(0).to_string())
		.collect();
	assert_eq!(values, ["true", "false", "true", "false", "none"]);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
