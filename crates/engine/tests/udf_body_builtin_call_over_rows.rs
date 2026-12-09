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

#[test]
fn a_vectorized_udf_calling_a_builtin_function_on_its_parameter_gives_one_result_per_row() {
	// The batch body passes the builtin a whole column, so popping a scalar must never become an internal error.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, a: int32 }");
	t.command("INSERT test::t [{ id: 1, a: -3 }, { id: 2, a: 4 }]");

	let result = t.inner().query_as(
		TestEngine::identity(),
		"UDF f ($x: int32) { RETURN math::abs($x) }; FROM test::t | sort { id: asc } | map { v: f(a) }",
		Params::None,
	);

	if let Some(err) = result.error {
		panic!("the call must succeed, got {:?}", err.diagnostic());
	}
	let column = frame_column(&result.frames[0], "v").unwrap().expect("column v");
	let values: Vec<String> = (0..column.len()).map(|i| column.get_value(i).to_string()).collect();
	assert_eq!(values, vec!["3", "4"]);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
