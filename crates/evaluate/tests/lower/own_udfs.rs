// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_core::value::column::{factory, nulls::with_nulls};
use reifydb_value::value::Value;

use crate::common::{
	Env, Recorded, and, batch, between, bool, column, contains, is_variant, none, number, strings, xor,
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
			let lowered = env.lowered(&expression, batch(vec![factory::int32("r", [1])])).unwrap();
			let old = recorded.old(&env, &expression, batch(vec![factory::int32("r", [1])])).unwrap();
			assert_eq!(lowered.0, old.0, "field of {expression:?}");
			assert_eq!(strings(&lowered), strings(&old), "values of {expression:?}");
		}
	}
}

#[test]
fn xor_over_columns_matches_the_old_path() {
	// Columns run through the same kernel, so the per-row answers and the field must equal today's.
	let mut recorded = Recorded::inline(&[
		"Field { name: \"l xor r\", data_type: Boolean } [\"false\", \"true\", \"true\", \"false\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		factory::bool("l", [true, true, false, false]),
		factory::bool("r", [true, false, true, false]),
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
	let input = batch(vec![factory::int32("v", [1])]);
	let expression = xor(column("v"), bool("true"));

	let lowered = env.lowered(&expression, input.clone()).unwrap_err();

	assert_eq!(lowered.code, recorded.old(&env, &expression, input).unwrap_err().code);
}

#[test]
fn contains_matches_the_old_path_on_list_rows() {
	// A row's list must hold every item, so the and over items and the false for non-lists must stay as today.
	let mut recorded = Recorded::inline(&[
		"Field { name: \"contains\", data_type: Boolean } [\"true\", \"false\", \"false\"]",
		"Field { name: \"contains\", data_type: Boolean } [\"true\", \"false\", \"false\"]",
		"Field { name: \"contains\", data_type: Boolean } [\"true\", \"true\", \"true\"]",
	]);
	let env = Env::new();
	let input = batch(vec![factory::any(
		"l",
		[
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
		assert_eq!(lowered.0, old.0, "field of {expression:?}");
		assert_eq!(strings(&lowered), strings(&old), "values of {expression:?}");
	}
}

#[test]
fn is_variant_reads_the_tag_column_like_the_old_path() {
	// A variant test reads the hidden tag column; a missing or nullable tag must answer none as today.
	let mut recorded = Recorded::inline(&[
		"Field { name: \"is circle\", data_type: Boolean } [\"true\", \"false\", \"true\"]",
		"Field { name: \"is circle\", data_type: Boolean, nullable: true } [\"none\", \"none\", \"none\"]",
	]);
	let env = Env::new();
	let tagged = batch(vec![factory::uint8("shape_tag", [0, 1, 0])]);
	let untagged = batch(vec![factory::int32("other", [1, 2, 3])]);
	let expression = is_variant("shape", 0);
	for input in [tagged, untagged] {
		let lowered = env.lowered(&expression, input.clone()).unwrap();
		let old = recorded.old(&env, &expression, input).unwrap();
		assert_eq!(lowered.0, old.0);
		assert_eq!(strings(&lowered), strings(&old));
	}
}

#[test]
fn every_own_udf_kind_lowers_with_the_rest_of_its_expression() {
	// Each own udf must keep the between beside it answering per row over a nullable column.
	let env = Env::new();
	let input = batch(vec![
		masked(factory::int32("n", [5, 0]), vec![true, false]),
		factory::bool("b", [true, false]),
		factory::uint8("shape_tag", [0, 1]),
		factory::any("l", [Value::List(vec![Value::Int32(1)]), Value::List(vec![])]),
	]);
	let guard = || between(column("n"), number("0"), number("10"));
	for kind in [xor(column("b"), bool("true")), contains(column("l"), vec![number("1")]), is_variant("shape", 0)] {
		let expression = and(guard(), kind.clone());
		let lowered = env.lowered(&expression, input.clone()).unwrap();
		assert_eq!(strings(&lowered)[0], strings(&env.lowered(&kind, input.clone()).unwrap())[0], "{kind:?}");
	}
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
