// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

fn column_type(result_sets: &[ResultSet], name: &str) -> TypeSpec {
	let result_set = result_sets.last().expect("at least one result set");
	let (_, value_type, _) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing from {:?}", result_set.layout));
	TypeSpec {
		value_type: value_type.value_type,
		optional: value_type.optional,
	}
}

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { a: int32, b: int32 }");
	t.command("INSERT test::t [{ a: 1, b: 10 }, { a: 2, b: 20 }]");
	t
}

#[test]
fn inline_rows_inserted_into_a_table_keep_the_declared_plain_type() {
	// Every row gives a value, so the column must stay int32, never widen to Option(int32).
	let t = engine();

	let result_sets = t.command("INSERT test::t [{ a: 3, b: 30 }] RETURNING { a }");

	assert_eq!(column_type(&result_sets, "a"), TypeSpec::bare(ValueType::Int32));
}

#[test]
fn a_loop_row_over_present_values_keeps_the_plain_type() {
	// A row variable built from a present value must carry the value's type, never Option of it.
	let t = engine();

	let result_sets = t.query("LET $rows = FROM test::t; FOR $r IN $rows { $r }");

	assert_eq!(column_type(&result_sets, "a"), TypeSpec::bare(ValueType::Int32));
}

#[test]
fn aggregate_keys_with_no_none_keep_the_plain_type() {
	// No group key is none, so the key column must stay int32, never widen to Option(int32).
	let t = engine();

	let result_sets = t.query("FROM test::t | aggregate { total: math::sum(b) } by { a }");

	assert_eq!(column_type(&result_sets, "a"), TypeSpec::bare(ValueType::Int32));
}

#[test]
fn an_untyped_udf_result_with_no_input_keeps_the_plain_type() {
	// A udf with no declared return type must give its value's type, never Option of it.
	let t = engine();

	let result_sets = t.query("UDF m ($x) { RETURN $x }; map { v: m(cast(7, int32)) }");

	assert_eq!(column_type(&result_sets, "v"), TypeSpec::bare(ValueType::Int32));
}
