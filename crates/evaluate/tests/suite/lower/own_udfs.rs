// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::lower::common::{
	Env, Recorded, and, batch, between, bool, col, column, contains, is_variant, masked, none, number, strings, xor,
};

#[test]
fn xor_follows_the_old_truth_table_with_none() {
	// Xor has no DataFusion twin, so ours must answer every pair, none included, exactly as today.
	let mut recorded = Recorded::load("xor_follows_the_old_truth_table_with_none");
	let env = Env::new();
	let values = [bool("true"), bool("false"), none()];
	for left in &values {
		for right in &values {
			let expression = xor(left.clone(), right.clone());
			let lowered = env
				.lowered(&expression, batch(vec![col("r", ValueType::Int32, vec![Value::Int32(1)])]))
				.unwrap();
			let old = recorded
				.old(&env, &expression, batch(vec![col("r", ValueType::Int32, vec![Value::Int32(1)])]))
				.unwrap();
			assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1), "field of {expression:?}");
			assert_eq!(strings(&lowered), strings(&old), "values of {expression:?}");
		}
	}
}

#[test]
fn xor_over_columns_matches_the_old_path() {
	// Columns run through the same kernel, so the per-row answers and the field must equal today's.
	let mut recorded = Recorded::inline(&[
		"\"l xor r\" FieldType { value_type: Some(Bool), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"false\", \"true\", \"true\", \"false\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		col(
			"l",
			ValueType::Bool,
			vec![Value::Bool(true), Value::Bool(true), Value::Bool(false), Value::Bool(false)],
		),
		col(
			"r",
			ValueType::Bool,
			vec![Value::Bool(true), Value::Bool(false), Value::Bool(true), Value::Bool(false)],
		),
	]);
	let expression = xor(column("l"), column("r"));

	let lowered = env.lowered(&expression, input.clone()).unwrap();

	assert_eq!(lowered, recorded.old(&env, &expression, input).unwrap());
	assert_eq!(strings(&lowered), vec!["false", "true", "true", "false"]);
}

#[test]
fn xor_over_a_non_boolean_errors_like_the_old_path() {
	// The type check runs at lowering, so the code must still be today's.
	let mut recorded = Recorded::inline(&[
		"OPERATOR_013 \"vxortrue\" Cannot apply XOR operator to number [\"XOR is a logical operator that performs exclusive or on boolean values\", \"To convert numbers to boolean, use comparison operators like: value != 0\", \"For bitwise operations on integers, use the bitwise XOR (^) operator instead\"]",
	]);
	let env = Env::new();
	let input = batch(vec![col("v", ValueType::Int32, vec![Value::Int32(1)])]);
	let expression = xor(column("v"), bool("true"));

	let lowered = env.lowered(&expression, input.clone()).unwrap_err();

	assert_eq!(lowered.code, recorded.old(&env, &expression, input).unwrap_err().code);
}

#[test]
fn contains_matches_the_old_path_on_list_rows() {
	// A row's list must hold every item, so the and over items and the false for non-lists must stay as today.
	let mut recorded = Recorded::inline(&[
		"\"contains\" FieldType { value_type: Some(Bool), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"true\", \"false\", \"false\"]",
		"\"contains\" FieldType { value_type: Some(Bool), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"true\", \"false\", \"false\"]",
		"\"contains\" FieldType { value_type: Some(Bool), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"true\", \"true\", \"true\"]",
	]);
	let env = Env::new();
	let input = batch(vec![col(
		"l",
		ValueType::Any,
		vec![
			Value::List(vec![Value::Int32(1), Value::Int32(2)]),
			Value::List(vec![Value::Int32(2)]),
			Value::Int32(1),
		],
	)]);
	for expression in [
		contains(column("l"), vec![number("1")]),
		contains(column("l"), vec![number("1"), number("2")]),
		contains(column("l"), vec![]),
	] {
		let lowered = env.lowered(&expression, input.clone()).unwrap();
		let old = recorded.old(&env, &expression, input.clone()).unwrap();
		assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1), "field of {expression:?}");
		assert_eq!(strings(&lowered), strings(&old), "values of {expression:?}");
	}
}

#[test]
fn is_variant_reads_the_tag_column_like_the_old_path() {
	// A variant test reads the hidden tag column; a missing or nullable tag must answer none as today.
	let mut recorded = Recorded::inline(&[
		"\"is circle\" FieldType { value_type: Some(Bool), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"true\", \"false\", \"true\"]",
		"\"is circle\" FieldType { value_type: Some(Option(Bool)), bytes_max: None, dictionary_id: None, declared_type: None, sumtype: None } [\"none\", \"none\", \"none\"]",
	]);
	let env = Env::new();
	let tagged = batch(vec![col(
		"shape_tag",
		ValueType::Uint8,
		vec![Value::Uint8(0), Value::Uint8(1), Value::Uint8(0)],
	)]);
	let untagged =
		batch(vec![col("other", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2), Value::Int32(3)])]);
	let expression = is_variant("shape", 0);
	for input in [tagged, untagged] {
		let lowered = env.lowered(&expression, input.clone()).unwrap();
		let old = recorded.old(&env, &expression, input).unwrap();
		assert_eq!((&lowered.0, &lowered.1), (&old.0, &old.1));
		assert_eq!(strings(&lowered), strings(&old));
	}
}

#[test]
fn every_own_udf_kind_lowers_with_the_rest_of_its_expression() {
	// Each own udf must keep the between beside it answering per row over a nullable column.
	let env = Env::new();
	let input = batch(vec![
		masked(col("n", ValueType::Int32, vec![Value::Int32(5), Value::Int32(0)]), vec![true, false]),
		col("b", ValueType::Bool, vec![Value::Bool(true), Value::Bool(false)]),
		col("shape_tag", ValueType::Uint8, vec![Value::Uint8(0), Value::Uint8(1)]),
		col("l", ValueType::Any, vec![Value::List(vec![Value::Int32(1)]), Value::List(vec![])]),
	]);
	let guard = || between(column("n"), number("0"), number("10"));
	for kind in [xor(column("b"), bool("true")), contains(column("l"), vec![number("1")]), is_variant("shape", 0)] {
		let expression = and(guard(), kind.clone());
		let lowered = env.lowered(&expression, input.clone()).unwrap();
		assert_eq!(strings(&lowered)[0], strings(&env.lowered(&kind, input.clone()).unwrap())[0], "{kind:?}");
	}
}
