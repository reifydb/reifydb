// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::latency { g: int32, duration: int32 }");
	t.command("INSERT test::latency [{ g: 1, duration: 5 }, { g: 1, duration: 7 }]");
	t
}

fn column_text(result_sets: &[ResultSet], name: &str) -> Vec<String> {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, _, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing from {:?}", result_sets[0].layout));
	values.iter().map(|value| value.to_string()).collect()
}

#[test]
fn an_aggregate_over_a_column_named_like_a_type_reads_the_column() {
	// A column named duration is common for latency data, and reading it as the type makes the sum fail.
	let t = engine();

	let result_sets = t.query("FROM test::latency | aggregate { total: math::sum(duration) } by { g }");

	assert_eq!(column_text(&result_sets, "total"), vec!["12"]);
}

#[test]
fn a_type_argument_stays_a_type_next_to_a_column_of_the_same_name() {
	// is::type takes a value then a type, so only its second argument may read a name as a type.
	let t = engine();

	let result_sets = t.query(
		"FROM test::latency | map { is_int: is::type(duration, int32), is_dur: is::type(duration, duration) }",
	);

	assert_eq!(
		column_text(&result_sets, "is_int"),
		vec!["true", "true"],
		"the first argument must read the int32 column"
	);
	assert_eq!(
		column_text(&result_sets, "is_dur"),
		vec!["false", "false"],
		"the second argument must stay the duration type even though a duration column exists"
	);
}

#[test]
fn a_script_call_reads_a_variable_named_like_a_type_as_a_value_argument() {
	// Scripts compile calls to VM instructions, so a name as a value argument must load the variable, never the
	// type.
	let t = TestEngine::new();

	let result_sets = t.query("let $duration = 'slow'; let $r = is::type(duration, utf8); map { r: $r }");

	assert_eq!(column_text(&result_sets, "r"), vec!["true"]);
}

#[test]
fn a_script_type_argument_stays_a_type_next_to_a_variable_of_the_same_name() {
	// Only is::type argument 1 reads a name as a type, even when a variable of that name exists.
	let t = TestEngine::new();

	let result_sets = t.query("let $duration = 'slow'; let $r = is::type(duration, duration); map { r: $r }");

	assert_eq!(column_text(&result_sets, "r"), vec!["false"]);
}
