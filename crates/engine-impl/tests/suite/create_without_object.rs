// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::{error::Diagnostic, params::Params};

fn error(t: &TestEngine, rql: &str) -> Box<Diagnostic> {
	let r = t.inner().admin_as(TestEngine::identity(), rql, Params::None);
	r.error.unwrap_or_else(|| panic!("{rql} must be an error, got {:?}", r.result_sets)).0
}

fn refused(t: &TestEngine, rql: &str, expected: &str) {
	// A half-written create must name what is missing, otherwise the parser stops the whole engine.
	let diagnostic = error(t, rql);
	assert_eq!(diagnostic.code, "AST_005", "{rql}: {diagnostic:?}");
	assert!(diagnostic.message.contains(expected), "{rql}: {diagnostic:?}");
}

#[test]
fn create_as_a_column_name_is_an_error() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::a { id: int32 }");

	refused(&t, "FROM test::a MAP { create }", "expected an object to create, got }");
	refused(&t, "FROM test::a FILTER { create == 1 }", "expected an object to create, got ==");
}

#[test]
fn create_deferred_and_create_transactional_ask_for_a_view() {
	let t = TestEngine::new();

	refused(&t, "CREATE DEFERRED TABLE test::a { id: int32 }", "expected VIEW after CREATE DEFERRED");
	refused(&t, "CREATE TRANSACTIONAL TABLE test::a { id: int32 }", "expected VIEW after CREATE TRANSACTIONAL");
}

#[test]
fn a_create_that_ends_early_is_an_error() {
	// There is no next token to point at here, so this must not run past the end of the statement.
	let t = TestEngine::new();

	for rql in ["CREATE", "CREATE DEFERRED", "CREATE TRANSACTIONAL"] {
		let diagnostic = error(&t, rql);
		assert!(!diagnostic.code.is_empty(), "{rql}: {diagnostic:?}");
	}
}
