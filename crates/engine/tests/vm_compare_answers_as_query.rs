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

const OPERATORS: [&str; 6] = ["==", "!=", "<", "<=", ">", ">="];

const OPERANDS: [&str; 14] = [
	"2",
	"300",
	"cast(2, int64)",
	"cast(2, uint32)",
	"2.5",
	"cast(-0.0, float64)",
	"cast(0.0, float64)",
	"cast(2, float32)",
	"cast(1.5, decimal)",
	"\"a\"",
	"\"b\"",
	"true",
	"none",
	"cast(none, int32)",
];

#[test]
fn a_script_comparison_answers_exactly_what_the_same_comparison_answers_in_a_query() {
	// A script compare must give exactly the query's type, values or error, otherwise a LET and a map drift.
	let t = TestEngine::new();
	for op in OPERATORS {
		for left in OPERANDS {
			for right in OPERANDS {
				let operands = format!("LET $a = {left}; LET $b = {right};");
				let script = run(&t, &format!("{operands} LET $r = $a {op} $b; map {{ v: $r }}"));
				let query = run(&t, &format!("{operands} map {{ v: $a {op} $b }}"));
				assert_eq!(script, query, "{left} {op} {right}");
			}
		}
	}
}

#[test]
fn a_column_compared_with_one_value_in_a_function_answers_as_the_query_does_on_every_row() {
	// The single value must be repeated to every row, otherwise the answer covers one row or errors on length.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, a: Option(int32) }");
	t.command("INSERT test::t [{ id: 1, a: 1 }, { id: 2, a: 5 }, { id: 3, a: none }, { id: 4, a: 9 }]");
	for op in OPERATORS {
		for (left, right) in [("5", "a"), ("a", "5")] {
			let body = format!("{} {op} {}", left.replace('a', "$x"), right.replace('a', "$x"));
			let script = run(
				&t,
				&format!(
					"UDF m ($x) {{ RETURN {body} }}; FROM test::t | sort {{ id: ASC }} | map {{ v: m(a) }}"
				),
			);
			let query = run(
				&t,
				&format!("FROM test::t | sort {{ id: ASC }} | map {{ v: {left} {op} {right} }}"),
			);
			assert!(
				matches!(&script, Answer::Column(_, values) if values.len() == 4),
				"{left} {op} {right}: {script:?}"
			);
			assert_eq!(script, query, "{left} {op} {right}");
		}
	}
}

#[derive(Debug, PartialEq)]
enum Answer {
	Column(String, Vec<String>),
	Error(String, String),
}

fn run(t: &TestEngine, rql: &str) -> Answer {
	let result = t.inner().query_as(TestEngine::identity(), rql, Params::None);
	if let Some(err) = result.error {
		let diagnostic = err.diagnostic();
		return Answer::Error(diagnostic.code.clone(), diagnostic.message.clone());
	}
	let column = frame_column(&result.frames.last().expect("a frame"), "v").unwrap().expect("column v");
	let values = (0..column.len()).map(|i| column.get_value(i).to_string()).collect();
	Answer::Column(column.get_type().to_string(), values)
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
