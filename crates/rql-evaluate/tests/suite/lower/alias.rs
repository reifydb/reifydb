// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::lower::common::{Env, Recorded, alias, arith, batch, col, column, strings};

#[test]
fn an_alias_over_a_column_lowers_to_the_column_renamed() {
	// A map output column is named by its alias, so keeping the inner name would rename the user's column.
	let mut recorded = Recorded::inline(&[
		"\"x\" FieldType { value_type: Int32, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"1\", \"2\"]",
	]);
	let env = Env::new();
	let input = batch(vec![col("a", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)])]);
	let expression = alias("x", column("a"));

	let lowered = env.lowered(&expression, input.clone()).unwrap();
	let old = recorded.old(&env, &expression, input).unwrap();

	assert_eq!(lowered, old);
	assert_eq!(lowered.0, "x");
	assert_eq!(strings(&lowered), vec!["1", "2"]);
}

#[test]
fn an_alias_over_arithmetic_keeps_the_arith_type_and_takes_the_alias_name() {
	// The rename must touch only the name, never the promoted type or nullability of the node below it.
	let mut recorded = Recorded::inline(&[
		"\"total\" FieldType { value_type: Int64, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"3\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		col("l", ValueType::Int32, vec![Value::Int32(1)]),
		col("r", ValueType::Int32, vec![Value::Int32(2)]),
	]);
	let expression = alias("total", arith("+", column("l"), column("r")));

	let lowered = env.lowered(&expression, input.clone()).unwrap();
	let old = recorded.old(&env, &expression, input).unwrap();

	assert_eq!(lowered, old);
	assert_eq!(lowered.0, "total");
	assert_eq!((lowered.1.value_type.clone(), lowered.1.optional), (ValueType::Int64, false));
	assert_eq!(strings(&lowered), vec!["3"]);
}
