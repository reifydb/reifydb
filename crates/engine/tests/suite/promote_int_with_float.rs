// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::typed_columns;
use reifydb_value::{params::Params, value::value_type::ValueType};

#[test]
fn clamp_of_an_int_by_a_float_bound_keeps_the_fraction() {
	// Promoting int with float64 to int casts the 0.5 bound down to a whole number before clamping.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { a: int64, f: float64 }");
	t.command("INSERT test::t [{ a: 0, f: 0.5 }, { a: 20, f: 0.5 }]");
	let r = t.inner().query_as(
		TestEngine::identity(),
		"FROM test::t | sort { a: asc } | map { v: math::clamp(a, f, 10) }",
		Params::None,
	);
	if let Some(e) = r.error {
		panic!("query failed: {e:?}")
	}
	let (_, value_type, values) = typed_columns(&r.frames[0].layout, &r.frames[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "v")
		.expect("column v");
	let values: Vec<String> = values.iter().map(|value| value.to_string()).collect();
	assert_eq!((value_type.value_type, value_type.optional), (ValueType::Float64, false));
	assert_eq!(values, vec!["0.5", "10"]);
}
