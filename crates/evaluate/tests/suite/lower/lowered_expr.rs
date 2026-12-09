// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::lower::common::{Env, Recorded, and, batch, between, col, column, compare, field_access, masked, number};

#[test]
fn a_field_on_a_non_variable_object_keeps_the_old_error() {
	// A field on any other object must still run the object first and raise the old error.
	let mut recorded = Recorded::inline(&[
		"RUNTIME_009 \"\" Field 'f' not found on variable '<expression>' []",
		"QUERY_001 \"missing\" column not found []",
	]);
	let env = Env::new();
	let input = batch(vec![col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)])]);

	for (object, code) in [("a", "RUNTIME_009"), ("missing", "QUERY_001")] {
		let expression = field_access(column(object), "f");
		let lowered = env.lowered(&expression, input.clone()).unwrap_err();
		let old = recorded.old(&env, &expression, input.clone()).unwrap_err();
		assert_eq!(lowered, old, "error of {object}.f");
		assert_eq!(lowered.code, code, "code of {object}.f");
	}
}

#[test]
fn a_field_on_a_non_variable_object_lowers_with_the_rest_of_its_expression() {
	// The field error must surface at run time after the between over a nullable column answers.
	let env = Env::new();
	let input = batch(vec![masked(
		col("a", ValueType::Int32, vec![Value::Int32(5), Value::Int32(0), Value::Int32(20)]),
		vec![true, false, true],
	)]);
	let expression = and(
		between(column("a"), number("2"), number("10")),
		compare("==", field_access(number("1"), "y"), number("1")),
	);

	let lowered = env.lowered(&expression, input).unwrap_err();

	assert_eq!(lowered.code, "RUNTIME_009");
}
