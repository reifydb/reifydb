// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use std::{
	env::{current_exe, var_os},
	process::Command,
};

use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{params::Params, value::value_type::ValueType};

const CHILD: &str = "REIFYDB_CAST_LIST_TO_TEXT_CHILD";

#[test]
fn casting_a_list_to_utf8_returns_instead_of_overflowing_the_stack() {
	// A stack overflow aborts the whole process, so the query must run in a child process.
	if var_os(CHILD).is_some() {
		let t = TestEngine::new();
		let result = t.inner().query_as(TestEngine::identity(), "map { x: cast([1, 2], utf8) }", Params::None);
		if result.error.is_none() {
			let column = frame_column(&result.frames[0], "x").unwrap().expect("x column");
			assert_eq!(column.get_type(), ValueType::Utf8);
		}
		return;
	}

	let module = module_path!().split_once("::").map(|(_, rest)| rest).unwrap();
	let name = format!("{module}::casting_a_list_to_utf8_returns_instead_of_overflowing_the_stack");
	let output = Command::new(current_exe().unwrap())
		.args([name.as_str(), "--exact", "--nocapture", "--test-threads=1"])
		.env(CHILD, "1")
		.output()
		.unwrap();

	let stdout = String::from_utf8_lossy(&output.stdout);
	let stderr = String::from_utf8_lossy(&output.stderr);
	assert!(output.status.success(), "the cast must return, the child ended with {}:\n{stderr}", output.status);
	assert!(stdout.contains("1 passed"), "the child must have run this test:\n{stdout}");
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
