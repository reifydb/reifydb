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

#[derive(Debug, PartialEq)]
enum Answer {
	Column(Vec<String>),
	Error(String, String),
}

fn run(t: &TestEngine, rql: &str) -> Answer {
	let result = t.inner().query_as(TestEngine::identity(), rql, Params::None);
	if let Some(err) = result.error {
		let diagnostic = err.diagnostic();
		return Answer::Error(diagnostic.code, diagnostic.message);
	}
	let column = frame_column(&result.frames.last().expect("a frame"), "v").unwrap().expect("column v");
	Answer::Column((0..column.len()).map(|i| column.get_value(i).to_string()).collect())
}

#[test]
fn a_function_in_a_body_over_rows_answers_none_only_on_the_none_row_and_the_one_row_value_elsewhere() {
	// A per-row loop that answers none for the whole batch, or skips the none row, would shift or blank the values.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, a: Option(int32) }");
	t.command("INSERT test::t [{ id: 1, a: -3 }, { id: 2, a: none }, { id: 3, a: 7 }]");
	let udf = "UDF m ($x) { RETURN math::abs($x) };";
	let mut expected = Vec::new();
	for literal in ["-3", "none", "7"] {
		match run(&t, &format!("{udf} map {{ v: m({literal}) }}")) {
			Answer::Column(values) => expected.extend(values),
			error => panic!("one row call of m({literal}) failed: {error:?}"),
		}
	}
	let over_rows = run(&t, &format!("{udf} FROM test::t | sort {{ id: ASC }} | map {{ v: m(a) }}"));
	assert_eq!(over_rows, Answer::Column(expected.clone()));
	assert_eq!(expected, vec!["3".to_string(), "none".to_string(), "7".to_string()]);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
