// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[allow(dead_code)]
#[path = "lower/common.rs"]
mod common;

use std::str::FromStr;

use common::{Column, Env, Output, arith, batch, cast, col, column, compare, frag, number, prefix, rows, strings};
use reifydb_core::expression::{Expression, compound::PrefixOperator, constant::ConstantExpression};
use reifydb_evaluate::{expression::context::EvalContext, tree::row::eval_constant};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		value_type::{ValueType, field::FieldType},
	},
};

fn compared(op: &str, left: Column, right: Column) -> Vec<Option<bool>> {
	let left = col("left", left.1.value_type, left.2);
	let right = col("right", right.1.value_type, right.2);
	let output =
		Env::new().lowered(&compare(op, column("left"), column("right")), batch(vec![left, right])).unwrap();
	output.2.iter()
		.map(|value| match value {
			Value::Bool(value) => Some(*value),
			Value::None {
				..
			} => None,
			other => panic!("comparison must return Bool rows, got {other:?}"),
		})
		.collect()
}

fn computed(op: &str, left: Column, right: Column) -> Result<Output, ValueError> {
	let left = col("left", left.1.value_type, left.2);
	let right = col("right", right.1.value_type, right.2);
	Env::new().lowered(&arith(op, column("left"), column("right")), batch(vec![left, right]))
}

fn dec(text: &str) -> Decimal {
	Decimal::from_str(text).unwrap()
}

fn decimal_type(precision: u8, scale: u8) -> ValueType {
	ValueType::decimal(Precision::new(precision), Scale::new(scale))
}

fn decimal(precision: u8, scale: u8, values: &[&str]) -> Column {
	col("", decimal_type(precision, scale), values.iter().map(|text| Value::Decimal(dec(text))).collect())
}

fn type_of(literal: &(FieldType, Value)) -> ValueType {
	literal.0.value_type.clone()
}

fn literal(text: &str) -> Result<(FieldType, Value), ValueError> {
	let ctx = EvalContext::testing();
	let expr = Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(text),
	});
	eval_constant(&expr, &ctx)
}

#[test]
fn decimal_compares_against_int32_through_the_kernel() {
	// The rescale to the common scale must keep 1.50 above 1 and 3.00 equal to 3, on both sides.
	let left = || decimal(10, 2, &["1.50", "-2.25", "3.00", "12345678.99"]);
	let right = || col("", ValueType::Int32, [1, -2, 3, 12345679].into_iter().map(Value::Int32).collect());

	assert_eq!(compared(">", left(), right()), [Some(true), Some(false), Some(false), Some(false)]);
	assert_eq!(compared("==", left(), right()), [Some(false), Some(false), Some(true), Some(false)]);
	assert_eq!(compared("<", right(), left()), [Some(true), Some(false), Some(false), Some(false)]);
}

#[test]
fn decimal_compares_against_uint64_including_u64_max() {
	// u64::MAX has 20 digits, so a target narrower than decimal(22, 2) would wrap it negative.
	let left = || decimal(10, 2, &["1.50", "0.00", "3.00", "99999999.99"]);
	let right = || col("", ValueType::Uint64, [1, 0, 3, u64::MAX].into_iter().map(Value::Uint64).collect());

	assert_eq!(compared(">", left(), right()), [Some(true), Some(false), Some(false), Some(false)]);
	assert_eq!(compared("==", left(), right()), [Some(false), Some(true), Some(true), Some(false)]);
	assert_eq!(compared("<", left(), right()), [Some(false), Some(false), Some(false), Some(true)]);
}

#[test]
fn decimal_compares_against_float64() {
	// The unscaled value must be divided by 10^scale, otherwise 1.50 would read as 150.0.
	let left = || decimal(10, 2, &["1.50", "-2.25", "3.00", "0.10"]);
	let right = || col("", ValueType::Float64, [1.5, -2.25, 2.99, 0.1].into_iter().map(Value::float64).collect());

	assert_eq!(compared("==", left(), right()), [Some(true), Some(true), Some(false), Some(true)]);
	assert_eq!(compared(">", left(), right()), [Some(false), Some(false), Some(true), Some(false)]);
}

#[test]
fn equal_values_of_different_scale_compare_equal() {
	// 1.5 and 1.50 are one value; comparing raw unscaled 15 against 150 would say they differ.
	let left = || decimal(2, 1, &["1.5", "1.5", "-0.5"]);
	let right = || decimal(5, 2, &["1.50", "1.51", "-0.50"]);

	assert_eq!(compared("==", left(), right()), [Some(true), Some(false), Some(true)]);
	assert_eq!(compared("<", left(), right()), [Some(false), Some(true), Some(false)]);
}

#[test]
fn decimal128_against_decimal256_columns() {
	// The two widths must meet in one comparable form; a mismatch would fail or compare the wrong digits.
	let narrow = decimal(10, 2, &["1.25", "-7.00"]);
	let wide = decimal(60, 4, &["1.2500", "123456789012345678901234567890123456789012345678901.0000"]);

	assert_eq!(compared("==", narrow, wide), [Some(true), Some(false)]);
}

#[test]
fn arithmetic_result_types_follow_the_fixed_rules() {
	// add/sub: max scale and one more digit; mul: both add; div: scale at least 6; rem: the narrower integer part.
	let left = || decimal(10, 2, &["12.34"]);
	let right = || decimal(5, 3, &["1.500"]);

	let cases = [
		("+", decimal_type(12, 3), "13.840"),
		("-", decimal_type(12, 3), "10.840"),
		("*", decimal_type(15, 5), "18.51000"),
		("/", decimal_type(17, 6), "8.226667"),
		("%", decimal_type(5, 3), "0.340"),
	];
	for (op, ty, text) in cases {
		let result = computed(op, left(), right()).unwrap();
		assert_eq!((result.1.value_type.clone(), result.1.optional), (ty, false), "type of {op}");
		assert_eq!(strings(&result), [text], "value of {op}");
	}
}

#[test]
fn a_product_trims_its_scale_only_down_to_what_the_whole_digits_leave() {
	// Whole digits 30 + 10 leave 36 fraction digits, so trimming to 6 would round away digits that still fit.
	let product = computed("*", decimal(60, 30, &["1.5"]), decimal(30, 20, &["1.5"])).unwrap();
	assert_eq!((product.1.value_type.clone(), product.1.optional), (decimal_type(76, 36), false));
	assert_eq!(strings(&product), [format!("2.25{}", "0".repeat(34))]);
}

#[test]
fn prefix_minus_keeps_precision_and_scale() {
	// Negation must not fall back to a default decimal(76, 10) or drop the column scale.
	let input = decimal(10, 2, &["1.50", "-0.25"]);
	let input = col("column", input.1.value_type, input.2);
	let result = Env::new()
		.lowered(&prefix(PrefixOperator::Minus(frag("-")), column("column")), batch(vec![input]))
		.unwrap();
	assert_eq!((result.1.value_type.clone(), result.1.optional), (decimal_type(10, 2), false));
	assert_eq!(strings(&result), ["-1.50", "0.25"]);
}

#[test]
fn a_decimal_literal_takes_precision_and_scale_from_its_text() {
	// The text decides the type; 1.50 keeps scale 2 and 0.05 needs precision 2 to hold two fraction digits.
	let cases = [
		("1.50", ValueType::decimal(Precision::new(3), Scale::new(2))),
		("0.05", ValueType::decimal(Precision::new(2), Scale::new(2))),
		("123.4", ValueType::decimal(Precision::new(4), Scale::new(1))),
	];
	for (text, ty) in cases {
		assert_eq!(type_of(&literal(text).unwrap()), ty, "literal {text}");
	}
	assert!(matches!(literal("1e3").unwrap().1, Value::Decimal(_)));
	assert!(matches!(literal("1E3").unwrap().1, Value::Decimal(_)));
}

#[test]
fn an_integer_literal_takes_the_narrowest_type_then_u128_then_int() {
	// I8 .. i128, then u128, then decimal; a negative past i128 must become a decimal, not an error.
	assert_eq!(type_of(&literal("127").unwrap()), ValueType::Int8);
	assert_eq!(type_of(&literal("170141183460469231731687303715884105727").unwrap()), ValueType::Int128);
	assert_eq!(type_of(&literal("170141183460469231731687303715884105728").unwrap()), ValueType::Uint128);
	assert_eq!(
		type_of(&literal("340282366920938463463374607431768211456").unwrap()),
		ValueType::decimal(Precision::new(39), Scale::new(0))
	);
	assert_eq!(
		type_of(&literal("-170141183460469231731687303715884105729").unwrap()),
		ValueType::decimal(Precision::new(39), Scale::new(0))
	);
}

#[test]
fn a_77_digit_literal_is_a_range_error() {
	// Past 76 digits there is no family type; the literal must fail instead of saturating.
	let err = literal(&"1".repeat(77)).unwrap_err();
	assert_eq!(err.0.code, "NUMBER_002");
	let err = literal(&format!("{}.5", "1".repeat(76))).unwrap_err();
	assert_eq!(err.0.code, "NUMBER_002");
}

#[test]
fn an_explicit_cast_still_rounds_before_the_write() {
	// A cast rounds half up to the target scale; truncating would give 1.23 instead of 1.24.
	let target = decimal_type(10, 2);
	let column = Env::new().lowered(&cast(number("1.235"), target), rows(1)).unwrap();
	assert_eq!(strings(&column), vec!["1.24"]);
}
