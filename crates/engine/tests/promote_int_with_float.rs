// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{params::Params, value::value_type::ValueType};

#[test]
fn clamp_of_an_int_by_a_float_bound_keeps_the_fraction() {
	// Promoting int with float64 to int casts the 0.5 bound down to a whole number before clamping.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { a: int64, f: float64 }");
	t.command("INSERT test::t [{ a: 0, f: 0.5 }, { a: 20, f: 0.5 }]");
	let r = t.inner().query_as(
		TestEngine::identity(),
		"FROM test::t | sort { a: asc } | map { v: math::clamp(a, f, 10) }",
		Params::None,
	);
	if let Some(e) = r.error {
		panic!("query failed: {e:?}")
	}
	let column = frame_column(&r.frames[0], "v").unwrap().expect("column v");
	let values: Vec<String> = (0..column.len()).map(|i| column.get_value(i).to_string()).collect();
	assert_eq!(column.get_type(), ValueType::Float64);
	assert_eq!(values, vec!["0.5", "10"]);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
