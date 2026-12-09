// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use std::{
	env::{current_exe, var_os},
	process::Command,
};

use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;

const CHILD: &str = "REIFYDB_PROCEDURE_NAMED_LIKE_A_BUILTIN_CHILD";

fn r_text(frames: &[Frame]) -> Vec<String> {
	assert_eq!(frames.len(), 1, "expected exactly one frame, got {}", frames.len());
	let column = frame_column(&frames[0], "r").unwrap().expect("r column");
	(0..column.len()).map(|i| column.as_string(i)).collect()
}

#[test]
fn a_procedure_named_like_a_builtin_reads_a_variable_where_the_builtin_takes_a_type() {
	// The procedure takes plain utf8, so it must never borrow the builtin's type argument.
	if var_os(CHILD).is_some() {
		let t = TestEngine::new();
		t.admin("CREATE NAMESPACE ns");
		t.admin("CREATE NAMESPACE is");
		t.admin("CREATE PROCEDURE ns::echo { value: utf8, kind: utf8 } AS { map { r: $kind } }");
		t.admin("CREATE PROCEDURE is::type { value: utf8, kind: utf8 } AS { map { r: $kind } }");

		let plain =
			r_text(&t.command("let $duration = 'slow'; let $r = ns::echo('a', duration); map { r: $r.r }"));
		assert_eq!(plain, vec!["slow"], "a bare name as a value argument must load the variable");
		let shadowing =
			r_text(&t.command("let $duration = 'slow'; let $r = is::type('a', duration); map { r: $r.r }"));
		assert_eq!(
			shadowing, plain,
			"a procedure named is::type must bind its arguments like any other procedure"
		);
		return;
	}

	let module = module_path!().split_once("::").map(|(_, rest)| rest).unwrap();
	let name =
		format!("{module}::a_procedure_named_like_a_builtin_reads_a_variable_where_the_builtin_takes_a_type");
	let output = Command::new(current_exe().unwrap())
		.args([name.as_str(), "--exact", "--nocapture", "--test-threads=1"])
		.env(CHILD, "1")
		.output()
		.unwrap();

	let stdout = String::from_utf8_lossy(&output.stdout);
	let stderr = String::from_utf8_lossy(&output.stderr);
	assert!(output.status.success(), "the child ended with {}:\n{stdout}\n{stderr}", output.status);
	assert!(stdout.contains("1 passed"), "the child must have run this test:\n{stdout}");
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
