// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { g: int32, a: int32, b: Option(int32) }");
	t.command("INSERT test::t [{ g: 1, a: 10, b: 3 }, { g: 2, a: 5, b: none }, { g: 2, a: 7, b: none }]");
	t
}

fn column_type(result_sets: &[ResultSet], name: &str) -> TypeSpec {
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, value_type, _) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing from {:?}", result_sets[0].layout));
	TypeSpec {
		value_type: value_type.value_type,
		optional: value_type.optional,
	}
}

fn assert_same_type_as_populated(t: &TestEngine, populated: &str, other: &str, rows: usize) {
	// A Bool on both sides would pass the equality, so the populated type itself must be the real one.
	let expected = column_type(&t.query(populated), "x");
	assert_ne!(expected, TypeSpec::optional(ValueType::Bool), "populated query: {populated}");
	assert_ne!(expected, TypeSpec::bare(ValueType::Bool), "populated query: {populated}");

	let result_sets = t.query(other);
	assert_eq!(TestEngine::row_count(&result_sets), rows, "query: {other}");
	assert_eq!(column_type(&result_sets, "x"), expected, "query: {other}");
}

#[test]
fn a_difference_over_an_empty_result_has_the_type_a_populated_result_has() {
	// An empty batch reports every optional operand as none, which used to type the result as Bool.
	let t = engine();

	assert_same_type_as_populated(
		&t,
		"FROM test::t | filter { g == 1 } | map { x: a - b }",
		"FROM test::t | filter { a > 1000 } | map { x: a - b }",
		0,
	);
}

#[test]
fn a_difference_whose_operand_is_none_in_every_row_has_the_type_a_populated_result_has() {
	// A batch that happens to hold only none must not change the column type a client sees for the same query.
	let t = engine();

	assert_same_type_as_populated(
		&t,
		"FROM test::t | filter { g == 1 } | map { x: a - b }",
		"FROM test::t | filter { g == 2 } | map { x: a - b }",
		2,
	);
}

#[test]
fn a_negation_whose_operand_is_none_in_every_row_has_the_type_a_populated_result_has() {
	// The unary path has its own all-none shortcut and must derive the type the same way the binary path does.
	let t = engine();

	assert_same_type_as_populated(
		&t,
		"FROM test::t | filter { g == 1 } | map { x: -b }",
		"FROM test::t | filter { g == 2 } | map { x: -b }",
		2,
	);
}

#[test]
fn a_vectorized_udf_over_an_empty_result_has_the_type_a_populated_result_has() {
	// A UDF node that skips the empty batch leaves its result column missing, which the lookup turns into Bool.
	let t = engine();

	assert_same_type_as_populated(
		&t,
		"UDF twice ($x: int32) { RETURN $x * 2 }; FROM test::t | filter { g == 1 } | map { x: twice(a) }",
		"UDF twice ($x: int32) { RETURN $x * 2 }; FROM test::t | filter { a > 1000 } | map { x: twice(a) }",
		0,
	);
}

#[test]
fn an_operand_that_is_a_literal_none_still_gives_none() {
	// A literal none has no type to derive from, so it must keep yielding none rather than a type error.
	let t = engine();

	let result_sets = t.query("FROM test::t | filter { g == 1 } | map { x: a - none }");

	assert_eq!(TestEngine::row_count(&result_sets), 1);
	let (_, _, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows).into_iter().next().unwrap();
	assert_eq!(values[0].to_string(), "none");
}
