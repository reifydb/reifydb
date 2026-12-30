// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::value::{Value, datetime::DateTime};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32 }");
	t.command("INSERT test::t [{ id: 1 }]");
	t
}

#[test]
fn reading_time_from_an_object_without_a_time_declaration_returns_its_insert_time() {
	// An undeclared object is processing time, so #time must be the insert clock, never none or an error.
	let t = engine();

	let result_sets = t.query("FROM test::t | map { #time }");

	let result_set = &result_sets[0];
	let column = result_set.layout.position("time").expect("the projected #time column");
	let times: Vec<Value> =
		result_set.rows.iter().map(|row| result_set.layout.values(row)[column].clone()).collect();
	assert_eq!(times, vec![Value::DateTime(DateTime::from_millis(1_000))]);
}
