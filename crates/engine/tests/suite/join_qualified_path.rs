// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::{error::Diagnostic, params::Params, value::Value};

fn error(t: &TestEngine, rql: &str) -> Box<Diagnostic> {
	let r = t.inner().admin_as(TestEngine::identity(), rql, Params::None);
	r.error.unwrap_or_else(|| panic!("{rql} must be an error, got {:?}", r.result_sets)).0
}

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE n");
	t.admin("CREATE NAMESPACE n::deep");
	t.admin("CREATE TABLE n::a { id: int32 }");
	t.admin("CREATE TABLE n::b { id: int32, name: utf8 }");
	t.admin("CREATE TABLE n::deep::b { id: int32, name: utf8 }");
	t.command("INSERT n::a [{ id: 1 }, { id: 2 }, { id: 3 }]");
	t.command("INSERT n::b [{ id: 2, name: 'near' }, { id: 3, name: 'far' }]");
	t.command("INSERT n::deep::b [{ id: 3, name: 'deep' }]");
	t
}

fn columns(result_sets: &[ResultSet]) -> Vec<(String, Vec<Value>)> {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.map(|(name, _, values)| (name, values))
		.collect()
}

fn names(t: &TestEngine, rql: &str) -> Vec<Value> {
	columns(&t.query(rql))
		.into_iter()
		.find(|(name, _)| name == "x_name")
		.unwrap_or_else(|| panic!("column x_name missing from {rql}"))
		.1
}

#[test]
fn a_path_without_from_joins_like_the_same_path_with_from() {
	// Both spellings name one table, so any difference means the path was resolved to something else.
	let t = engine();

	for join in ["JOIN", "LEFT JOIN"] {
		for path in ["n::b", "n::deep::b"] {
			let short = format!("FROM n::a {join} {{ {path} }} AS x USING (id, x.id) SORT {{ id: ASC }}");
			let long =
				format!("FROM n::a {join} {{ FROM {path} }} AS x USING (id, x.id) SORT {{ id: ASC }}");
			assert_eq!(columns(&t.query(&short)), columns(&t.query(&long)), "{short}");
		}
	}
}

#[test]
fn a_nested_namespace_reaches_its_own_table() {
	// Dropping a middle segment would silently read the table of the same name one level up.
	let t = engine();

	let near = "FROM n::a JOIN { n::b } AS x USING (id, x.id) SORT { id: ASC }";
	assert_eq!(names(&t, near), vec![Value::Utf8("near".to_string()), Value::Utf8("far".to_string())]);
	let deep = "FROM n::a JOIN { n::deep::b } AS x USING (id, x.id) SORT { id: ASC }";
	assert_eq!(names(&t, deep), vec![Value::Utf8("deep".to_string())]);
}

#[test]
fn a_path_without_from_takes_further_steps() {
	// Steps after the path must run on the joined side, otherwise the filter is lost.
	let t = engine();

	let rql = "FROM n::a JOIN { n::b | FILTER { id > 2 } } AS x USING (id, x.id)";
	assert_eq!(names(&t, rql), vec![Value::Utf8("far".to_string())]);
}

#[test]
fn a_path_to_a_missing_table_and_an_expression_are_errors() {
	// Neither names a table that exists, so both must be refused and never stop the engine.
	let t = engine();

	let missing = error(&t, "FROM n::a JOIN { n::nope } AS x USING (id, x.id)");
	assert_eq!(missing.code, "CA_004", "{:?}", missing);
	let expression = error(&t, "FROM n::a JOIN { 1 + 2 } AS x USING (id, x.id)");
	assert!(!expression.code.is_empty(), "{expression:?}");
}
