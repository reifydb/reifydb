// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::value_type::ValueType;

#[test]
fn a_decimal_sum_keeps_the_declared_scale_of_its_input() {
	// Catches the sum typed from its values or left unfitted instead of decimal(MAX, input scale) at compile.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { g: int32, d: decimal(10, 2) }");
	t.command("INSERT test::t [{ g: 1, d: 1.10 }, { g: 1, d: 2.20 }, { g: 2, d: 0.05 }]");

	let result_sets = t.query("FROM test::t | aggregate { s: math::sum(d) } by { g } | sort { g: asc }");

	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, value_type, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "s")
		.expect("column s");
	match &value_type.value_type {
		ValueType::Decimal {
			scale,
			..
		} => assert_eq!(scale.value(), 2, "the sum column must keep the input's declared scale"),
		other => panic!("the sum of decimals must be a decimal, got {other:?}"),
	}
	let texts: Vec<String> = values.iter().map(|value| value.to_string()).collect();
	assert_eq!(texts, vec!["3.30", "0.05"], "each group's sum must render with the declared two digits");
}
