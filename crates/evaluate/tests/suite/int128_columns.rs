// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[allow(dead_code)]
#[path = "lower/common.rs"]
mod common;

use common::{Column, Env, Output, arith, batch, col, column, compare, frag, prefix};
use reifydb_core::expression::compound::PrefixOperator;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

const TWO_POW_64: u128 = 1 << 64;

fn uint128(values: impl IntoIterator<Item = u128>) -> Vec<Value> {
	values.into_iter().map(Value::Uint128).collect()
}

fn uint64(values: impl IntoIterator<Item = u64>) -> Vec<Value> {
	values.into_iter().map(Value::Uint64).collect()
}

fn int128(values: impl IntoIterator<Item = i128>) -> Vec<Value> {
	values.into_iter().map(Value::Int128).collect()
}

fn int64(values: impl IntoIterator<Item = i64>) -> Vec<Value> {
	values.into_iter().map(Value::Int64).collect()
}

fn compared(op: &str, left: Column, right: Column) -> Vec<bool> {
	let left = col("left", left.1.value_type, left.2);
	let right = col("right", right.1.value_type, right.2);
	let output =
		Env::new().lowered(&compare(op, column("left"), column("right")), batch(vec![left, right])).unwrap();
	output.2.iter()
		.map(|value| match value {
			Value::Bool(value) => *value,
			other => panic!("expected a Bool row, got {other:?}"),
		})
		.collect()
}

fn added(left: Column, right: Column) -> Result<Output, ValueError> {
	let left = col("left", left.1.value_type, left.2);
	let right = col("right", right.1.value_type, right.2);
	Env::new().lowered(&arith("+", column("left"), column("right")), batch(vec![left, right]))
}

fn plus(input: Column) -> Output {
	let input = col("column", input.1.value_type, input.2);
	Env::new().lowered(&prefix(PrefixOperator::Plus(frag("+")), column("column")), batch(vec![input])).unwrap()
}

fn uint128_rows(output: &Output) -> Vec<u128> {
	assert_eq!((output.1.value_type.clone(), output.1.optional), (ValueType::Uint128, false));
	output.2.iter()
		.map(|value| match value {
			Value::Uint128(value) => *value,
			other => panic!("expected a Uint128 row, got {other:?}"),
		})
		.collect()
}

fn int128_rows(output: &Output) -> Vec<i128> {
	assert_eq!((output.1.value_type.clone(), output.1.optional), (ValueType::Int128, false));
	output.2.iter()
		.map(|value| match value {
			Value::Int128(value) => *value,
			other => panic!("expected an Int128 row, got {other:?}"),
		})
		.collect()
}

#[test]
fn uint128_compare_orders_rows_at_2_pow_64_and_u128_max() {
	// A lossy i256 read drops the bits above 64, so 2^64 and 2^64 + 1 would compare equal.
	let left = || col("", ValueType::Uint128, uint128([u128::MAX, TWO_POW_64, TWO_POW_64 + 1, u128::MAX - 1]));
	let right = || col("", ValueType::Uint128, uint128([u128::MAX, TWO_POW_64 + 1, TWO_POW_64, u128::MAX]));

	assert_eq!(compared("==", left(), right()), [true, false, false, false]);
	assert_eq!(compared("!=", left(), right()), [false, true, true, true]);
	assert_eq!(compared("<", left(), right()), [false, true, false, true]);
	assert_eq!(compared(">", left(), right()), [false, false, true, false]);
}

#[test]
fn uint128_compare_against_uint64_on_either_side() {
	// The left and right Uint128 reads are separate dispatch paths; either one losing the high bits breaks here.
	let wide = || col("", ValueType::Uint128, uint128([TWO_POW_64, u64::MAX as u128, u128::MAX]));
	let narrow = || col("", ValueType::Uint64, uint64([u64::MAX, u64::MAX, 0]));

	assert_eq!(compared(">", wide(), narrow()), [true, false, true]);
	assert_eq!(compared("==", wide(), narrow()), [false, true, false]);
	assert_eq!(compared("<", narrow(), wide()), [true, false, true]);
	assert_eq!(compared("==", narrow(), wide()), [false, true, false]);
}

#[test]
fn uint128_add_keeps_u128_max_and_2_pow_64_exact() {
	// A lossy i256 read or a result built with a default decimal type would change these sums.
	let sum = added(
		col("", ValueType::Uint128, uint128([u128::MAX - 1, TWO_POW_64, TWO_POW_64 - 1])),
		col("", ValueType::Uint128, uint128([1, TWO_POW_64, 1])),
	)
	.unwrap();

	assert_eq!(uint128_rows(&sum), [u128::MAX, 1 << 65, TWO_POW_64]);
}

#[test]
fn uint128_add_with_uint64_on_either_side() {
	// Each side of the dispatch reads Uint128 rows separately; the result must still be a Uint128 column type.
	let wide = || col("", ValueType::Uint128, uint128([u128::MAX - u64::MAX as u128, TWO_POW_64]));
	let narrow = || col("", ValueType::Uint64, uint64([u64::MAX, 1]));

	assert_eq!(uint128_rows(&added(wide(), narrow()).unwrap()), [u128::MAX, TWO_POW_64 + 1]);
	assert_eq!(uint128_rows(&added(narrow(), wide()).unwrap()), [u128::MAX, TWO_POW_64 + 1]);
}

#[test]
fn uint128_add_past_u128_max_is_an_error() {
	// Wrapping or saturating on overflow would hand back a wrong sum instead of the range error.
	let err = added(col("", ValueType::Uint128, uint128([u128::MAX])), col("", ValueType::Uint128, uint128([1])))
		.unwrap_err();

	assert_eq!(err.code, "NUMBER_002");
}

#[test]
fn int128_compare_orders_i128_min_and_max() {
	// Any narrowing of the signed 128 bit rows would flip or equalise these extremes.
	let left = || col("", ValueType::Int128, int128([i128::MIN, i128::MAX, i128::MIN, i128::MAX]));
	let right = || col("", ValueType::Int128, int128([i128::MAX, i128::MIN, i128::MIN, i128::MAX]));

	assert_eq!(compared("==", left(), right()), [false, false, true, true]);
	assert_eq!(compared("<", left(), right()), [true, false, false, false]);
	assert_eq!(compared(">", left(), right()), [false, true, false, false]);
}

#[test]
fn int128_compare_against_int64_on_either_side() {
	// i128 extremes lie outside i64, so a narrowing read on either side would make them equal to the i64 bounds.
	let wide = || col("", ValueType::Int128, int128([i128::MIN, i128::MAX, i64::MAX as i128]));
	let narrow = || col("", ValueType::Int64, int64([i64::MIN, i64::MAX, i64::MAX]));

	assert_eq!(compared("<", wide(), narrow()), [true, false, false]);
	assert_eq!(compared(">", wide(), narrow()), [false, true, false]);
	assert_eq!(compared("==", narrow(), wide()), [false, false, true]);
	assert_eq!(compared(">", narrow(), wide()), [true, false, false]);
}

#[test]
fn int128_add_keeps_i128_min_and_max_exact() {
	// A narrowed read or a result built with a default decimal type would change these sums.
	let sum = added(
		col("", ValueType::Int128, int128([i128::MIN, i128::MAX, i128::MIN + 1])),
		col("", ValueType::Int128, int128([0, 0, -1])),
	)
	.unwrap();
	assert_eq!(int128_rows(&sum), [i128::MIN, i128::MAX, i128::MIN]);

	let mixed = added(
		col("", ValueType::Int64, int64([i64::MAX])),
		col("", ValueType::Int128, int128([i128::MAX - i64::MAX as i128])),
	)
	.unwrap();
	assert_eq!(int128_rows(&mixed), [i128::MAX]);
}

#[test]
fn int128_add_past_i128_bounds_is_an_error() {
	// Wrapping or saturating at either i128 bound would hand back a wrong sum instead of the range error.
	let above = added(col("", ValueType::Int128, int128([i128::MAX])), col("", ValueType::Int128, int128([1])))
		.unwrap_err();
	assert_eq!(above.code, "NUMBER_002");

	let below = added(col("", ValueType::Int128, int128([i128::MIN])), col("", ValueType::Int128, int128([-1])))
		.unwrap_err();
	assert_eq!(below.code, "NUMBER_002");
}

#[test]
fn int128_prefix_plus_keeps_i128_min_and_max() {
	// The prefix result is rebuilt from values, so it must come back with the exact Int128 column type.
	let result = plus(col("", ValueType::Int128, int128([i128::MIN, i128::MAX])));

	assert_eq!(int128_rows(&result), [i128::MIN, i128::MAX]);
}
