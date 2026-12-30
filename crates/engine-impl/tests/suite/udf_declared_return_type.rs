// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

const LOOPY: &str = "UDF loopy ($x: int32): int32 { LET $i = 0; WHILE $i < 100 { IF $i >= $x { BREAK }; $i = $i + 1 }; RETURN $i }; ";
const TWICE: &str = "UDF twice ($x: int32): int16 { RETURN $x * 2 }; ";

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { g: int32, a: int32 }");
	t.command("INSERT test::t [{ g: 1, a: 10 }, { g: 2, a: 5 }]");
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

#[test]
fn a_udf_result_in_a_query_map_has_the_declared_return_type() {
	// A script call already casts to the declared type, so a map over rows must not hand back a different type.
	let t = engine();
	let script = column_type(&t.query(&format!("{LOOPY}let $v = loopy(3); map {{ v: $v }}")), "v");
	assert_eq!(script, TypeSpec::bare(ValueType::Int32), "the script path must honor the declared return type");

	let per_row = column_type(&t.query(&format!("{LOOPY}FROM test::t | map {{ x: loopy(a) }}")), "x");
	let vectorized = column_type(&t.query(&format!("{TWICE}FROM test::t | map {{ x: twice(a) }}")), "x");

	assert_eq!(
		(per_row, vectorized),
		(TypeSpec::bare(ValueType::Int32), TypeSpec::bare(ValueType::Int16)),
		"(per-row udf, vectorized udf)"
	);
}

#[test]
fn a_non_vectorized_udf_over_an_empty_result_has_its_declared_return_type() {
	// A filter that removes every row must not turn the column into Any, which breaks every aggregate over it.
	let t = engine();

	let result_sets = t.query(&format!("{LOOPY}FROM test::t | filter {{ a > 1000 }} | map {{ x: loopy(a) }}"));

	assert_eq!(TestEngine::row_count(&result_sets), 0);
	assert_eq!(column_type(&result_sets, "x"), TypeSpec::bare(ValueType::Int32));
}
