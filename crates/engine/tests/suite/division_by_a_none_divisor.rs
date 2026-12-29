// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::panic::{AssertUnwindSafe, catch_unwind};

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::params::Params;

fn values(result_sets: &[ResultSet], column: &str) -> String {
	let (_, _, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(name, _, _)| name == column)
		.unwrap_or_else(|| panic!("no column {column}"));
	let values: Vec<String> = values.iter().map(|value| value.to_string()).collect();
	format!("ok {values:?}")
}

fn query_outcome(t: &TestEngine, rql: &str, column: &str) -> String {
	match catch_unwind(AssertUnwindSafe(|| t.inner().query_as(TestEngine::identity(), rql, Params::None))) {
		Err(_) => "panic".to_string(),
		Ok(result) => match result.error {
			Some(err) => format!("error {}", err.diagnostic().code),
			None => values(&result.result_sets, column),
		},
	}
}

fn update_outcome(t: &TestEngine, rql: &str, table: &str, column: &str) -> String {
	match catch_unwind(AssertUnwindSafe(|| t.inner().command_as(TestEngine::identity(), rql, Params::None))) {
		Err(_) => "panic".to_string(),
		Ok(result) => match result.error {
			Some(err) => format!("error {}", err.diagnostic().code),
			None => values(&t.query(&format!("FROM {table} | sort {{ id: ASC }}")), column),
		},
	}
}

#[test]
fn a_none_divisor_yields_none_for_its_row_in_every_saturation_mode() {
	// A none slot holds a zero placeholder, so dividing by it must give none, never a division by zero error.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::e { id: int32, x: int32, y: Option(int32) }");
	t.admin("CREATE TABLE test::n { id: int32, x: int32, y: Option(int32), q: Option(int32) }");
	t.admin("CREATE COLUMN PROPERTY ON test::n.q { saturation: none }");
	t.command("INSERT test::e [{ id: 1, x: 10, y: 2 }, { id: 2, x: 10, y: none }]");
	t.command(
		"INSERT test::n [{ id: 1, x: 10, y: 2, q: 99 }, { id: 2, x: 10, y: none, q: 99 }, { id: 3, x: 10, y: 0, q: 99 }]",
	);

	let error_mode = query_outcome(&t, "FROM test::e | sort { id: ASC } | map { v: x / y }", "v");
	let none_mode = update_outcome(&t, "UPDATE test::n { q: x / y } FILTER { true }", "test::n", "q");

	assert_eq!(
		(error_mode.as_str(), none_mode.as_str()),
		(r#"ok ["5", "none"]"#, r#"ok ["5", "none", "none"]"#),
		"the error mode row is the bug; the none mode zero row proves that mode is live"
	);
}
