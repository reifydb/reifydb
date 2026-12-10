// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::{
	catalog::property::{ColumnPropertyKind, ColumnSaturationStrategy},
	evaluate::TargetColumn,
};
use reifydb_value::value::{
	Value,
	value_type::{ValueType, type_spec::TypeSpec},
};

use crate::lower::{
	common::{
		ARITH_OPS, Env, Recorded, arith, batch, bool, col, column, evaluate, masked, none, number, rows,
		strings, text,
	},
	compare::{nullable_column, samples},
};

#[test]
fn every_type_pair_computes_like_the_old_path() {
	// Any pair where the field, the values or the error differ is a filter that changes under the new path.
	let mut recorded = Recorded::load("every_type_pair_computes_like_the_old_path");
	let env = Env::new();

	for left in samples() {
		for right in samples() {
			let input =
				batch(vec![nullable_column("l", left.clone()), nullable_column("r", right.clone())]);
			for op in ARITH_OPS {
				let expression = arith(op, column("l"), column("r"));
				let lowered = env.lowered(&expression, input.clone());
				let old = recorded.old(&env, &expression, input.clone());
				assert_eq!(lowered, old, "{:?} {op} {:?}", left.0.get_type(), right.0.get_type());
			}
		}
	}
}

#[test]
fn int32_plus_int32_declares_an_int64_field() {
	// The declared field is what every node above reads, so it must be the promoted type, not the left type.
	let env = Env::new();
	let input = batch(vec![
		col("l", ValueType::Int32, vec![Value::Int32(1)]),
		col("r", ValueType::Int32, vec![Value::Int32(2)]),
	]);

	let lowered = env.lowered(&arith("+", column("l"), column("r")), input).unwrap();

	assert_eq!((lowered.1.value_type.clone(), lowered.1.optional), (ValueType::Int64, false));
}

#[test]
fn an_overflow_errors_with_the_same_span_as_the_old_path() {
	// The range error must point at the whole expression, not the operator token alone.
	let mut recorded = Recorded::inline(&[
		"NUMBER_002 \"l+r\" number out of range [\"valid range: -170_141_183_460_469_231_731_687_303_715_884_105_728 to 170_141_183_460_469_231_731_687_303_715_884_105_727\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		col("l", ValueType::Int128, vec![Value::Int128(i128::MAX)]),
		col("r", ValueType::Int128, vec![Value::Int128(1)]),
	]);
	let expression = arith("+", column("l"), column("r"));

	let lowered = env.lowered(&expression, input.clone()).unwrap_err();
	let old = recorded.old(&env, &expression, input).unwrap_err();

	assert_eq!(lowered.code, "NUMBER_002");
	assert_eq!(lowered, old);
}

#[test]
fn a_division_by_zero_errors_like_the_old_path() {
	// Division by zero must stay an error, never a none or an infinity.
	let mut recorded =
		Recorded::inline(&["NUMBER_007 \"l/r\" division by zero []", "NUMBER_007 \"l%r\" division by zero []"]);
	let env = Env::new();
	let input = batch(vec![
		col("l", ValueType::Int32, vec![Value::Int32(1)]),
		col("r", ValueType::Int32, vec![Value::Int32(0)]),
	]);

	for op in ["/", "%"] {
		let expression = arith(op, column("l"), column("r"));
		let lowered = env.lowered(&expression, input.clone()).unwrap_err();
		let old = recorded.old(&env, &expression, input.clone()).unwrap_err();
		assert_eq!(lowered.code, "NUMBER_007", "{op}");
		assert_eq!(lowered, old, "{op}");
	}
}

#[test]
fn the_none_saturation_policy_of_the_target_gives_none_on_overflow() {
	// The target column rides inside the lowered call, so its policy must still turn an overflow into none.
	let mut recorded = Recorded::inline(&[
		"\"l + r\" FieldType { value_type: Int128, optional: true, bytes_max: None, dictionary_id: None, sumtype: None } [\"none\"]",
	]);
	let env = Env::new();
	let input = batch(vec![
		col("l", ValueType::Int128, vec![Value::Int128(i128::MAX)]),
		col("r", ValueType::Int128, vec![Value::Int128(1)]),
	]);
	let expression = arith("+", column("l"), column("r"));
	let target = TargetColumn::Partial {
		source_name: None,
		column_name: None,
		column_type: TypeSpec::bare(ValueType::Int128),
		properties: vec![ColumnPropertyKind::Saturation(ColumnSaturationStrategy::None)],
	};
	let mut ctx = env.ctx();
	ctx.target = Some(target);

	let lowered = evaluate(&ctx, &input, &expression).unwrap();
	let old = recorded.answer(evaluate(&ctx, &input, &expression)).unwrap();

	assert_eq!(strings(&lowered), vec!["none"]);
	assert_eq!(lowered, old);
}

#[test]
fn text_plus_a_number_concatenates_like_the_old_path() {
	// Plus on text is ours, not DataFusion's, so it must keep concatenating.
	let mut recorded = Recorded::inline(&[
		"\"\\\"a\\\" + 1\" FieldType { value_type: Utf8, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"a1\"]",
		"\"1 + \\\"a\\\"\" FieldType { value_type: Utf8, optional: false, bytes_max: None, dictionary_id: None, sumtype: None } [\"1a\"]",
	]);
	let env = Env::new();

	for expression in [arith("+", text("a"), number("1")), arith("+", number("1"), text("a"))] {
		let lowered = env.lowered(&expression, rows(1)).unwrap();
		assert_eq!(lowered, recorded.old(&env, &expression, rows(1)).unwrap(), "{expression:?}");
	}
}

#[test]
fn an_all_none_operand_keeps_the_declared_field() {
	// The kernel types an all none batch from empty input, which must agree with the declared field.
	let mut recorded = Recorded::load("an_all_none_operand_keeps_the_declared_field");
	let env = Env::new();
	let input = batch(vec![
		masked(col("l", ValueType::Int32, vec![Value::Int32(0); 2]), vec![false; 2]),
		col("r", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)]),
	]);

	for op in ARITH_OPS {
		let expression = arith(op, column("l"), column("r"));
		let lowered = env.lowered(&expression, input.clone()).unwrap();
		assert_eq!(lowered, recorded.old(&env, &expression, input.clone()).unwrap(), "{op}");
	}
}

#[test]
fn an_untyped_none_operand_takes_the_other_sides_type() {
	// none plus a column answers none typed as that column, so the declared field must follow the same rule.
	let mut recorded = Recorded::load("an_untyped_none_operand_takes_the_other_sides_type");
	let env = Env::new();
	let input = batch(vec![col("r", ValueType::Int32, vec![Value::Int32(1), Value::Int32(2)])]);

	for op in ARITH_OPS {
		for expression in
			[arith(op, none(), column("r")), arith(op, column("r"), none()), arith(op, none(), none())]
		{
			let lowered = env.lowered(&expression, input.clone()).unwrap();
			assert_eq!(lowered, recorded.old(&env, &expression, input.clone()).unwrap(), "{expression:?}");
		}
	}
}

#[test]
fn a_bool_operand_errors_like_the_old_path() {
	// The kernel owns the type error, so it must come out with the same code and span as today.
	let mut recorded = Recorded::load("a_bool_operand_errors_like_the_old_path");
	let env = Env::new();

	for op in ARITH_OPS {
		let expression = arith(op, bool("true"), number("1"));
		let lowered = env.lowered(&expression, rows(1)).unwrap_err();
		assert_eq!(lowered, recorded.old(&env, &expression, rows(1)).unwrap_err(), "{op}");
	}
}
