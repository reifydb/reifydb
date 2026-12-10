// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_value::params::Params;

fn error(t: &TestEngine, rql: &str) -> (String, String) {
	let result = t.inner().query_as(TestEngine::identity(), rql, Params::None);
	let err = result.error.unwrap_or_else(|| panic!("{rql} must fail at compile"));
	let diagnostic = err.diagnostic();
	(diagnostic.code, diagnostic.message)
}

#[test]
fn an_untyped_udf_whose_body_reads_a_remote_source_asks_for_a_declared_return_type() {
	// Typing a body by running its remote fetch would contact the remote at compile; it must refuse instead.
	let t = TestEngine::new();
	t.admin("CREATE REMOTE NAMESPACE far WITH { grpc: 'localhost:50051' }");
	assert_eq!(
		error(&t, "UDF f ($x) { RETURN { from far::t } }; map { v: f(1) }"),
		(
			"CALLABLE_003".to_string(),
			"function `f` needs a declared return type: its body uses a remote source, which cannot be typed at compile"
				.to_string()
		)
	);
}

#[test]
fn an_untyped_udf_whose_body_calls_a_procedure_without_declared_output_asks_for_a_declared_return_type() {
	// A procedure with no declared output can only be typed by running it, which typing must never do.
	let t = TestEngine::new();
	assert_eq!(
		error(&t, "UDF g ($x) { RETURN subscription::ephemeral::inspect($x) }; from [{ a: 1 }, { a: 2 }] map { v: g(a) }"),
		(
			"CALLABLE_003".to_string(),
			"function `g` needs a declared return type: its body uses the procedure subscription::ephemeral::inspect, which declares no output, which cannot be typed at compile"
				.to_string()
		)
	);
}
