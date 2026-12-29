// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env::{current_exe, var_os},
	process::Command,
};

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};

const CHILD: &str = "REIFYDB_PROCEDURE_NAMED_LIKE_A_BUILTIN_CHILD";

fn r_text(result_sets: &[ResultSet]) -> Vec<String> {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, _, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "r")
		.expect("r column");
	values.iter().map(|value| value.to_string()).collect()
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
