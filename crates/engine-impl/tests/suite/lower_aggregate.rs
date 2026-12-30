// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, a: Option(int32) }");
	t.command("INSERT test::t [{ id: 1, a: 5 }, { id: 2, a: none }, { id: 3, a: 20 }]");
	t
}

#[test]
fn a_computed_slot_input_takes_the_lowered_path() {
	// A computed slot input must answer between per row over a nullable column, or a none row fails the batch.
	// The none row stays none, so count sees only the two defined rows.
	let t = engine();

	let result_sets = t.query("FROM test::t aggregate { n: math::count(a between 2 and 10) }");
	let n = result_sets[0].rows().next().unwrap().get::<i64>("n").unwrap().unwrap();

	assert_eq!(n, 2);
}

#[test]
fn a_post_aggregate_projection_keeps_its_type_value_and_error() {
	// Every node a map entry allows answers alike on both paths, so this pins the result, not the path.
	let t = engine();

	let result_sets = t.query("FROM test::t aggregate { v: math::sum(a) + 1 }");
	let (_, value_type, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "v")
		.expect("column v");
	assert_eq!(value_type.to_string(), "Option(Int128)");
	assert_eq!(values[0].to_string(), "26");

	let err = t.query_err("FROM test::t aggregate { v: math::sum(a) / 0 }");
	assert!(err.contains("NUMBER_007"), "{err}");
}
