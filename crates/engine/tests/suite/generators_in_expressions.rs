// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_value::params::Params;

fn error_code(t: &TestEngine, rql: &str) -> Option<String> {
	let result = t.inner().query_as(TestEngine::identity(), rql, Params::None);
	result.error.map(|err| err.diagnostic().code)
}

#[test]
fn a_generator_or_the_removed_gen_series_inside_an_expression_is_an_unknown_function() {
	// A generator found as a function in an expression would change the row count of a map, which no function may.
	let t = TestEngine::new();
	for rql in [
		"map { v: gen::series(1, 3) }",
		"map { v: series::generate(1, 3) }",
		"map { v: math::abs(series::generate(1, 3)) }",
	] {
		assert_eq!(error_code(&t, rql).as_deref(), Some("FUNCTION_001"), "{rql}");
	}
}
