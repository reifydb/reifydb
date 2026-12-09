// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::typed_columns;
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
	let (_, _, values) = typed_columns(&result.frames[0].layout, &result.frames[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "v")
		.expect("column v");
	let values: Vec<String> = values.iter().map(|value| value.to_string()).collect();
	assert_eq!(values, vec!["3", "4"]);
}
