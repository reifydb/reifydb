// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Display;

use reifydb_model::value::arith::context::{ArithContext, Overflow};
use reifydb_value::{error::ValueError, fragment::Fragment};

fn values<T: Display>(results: Vec<Result<Option<T>, ValueError>>) -> Vec<String> {
	results.into_iter()
		.map(|result| result.unwrap().map_or_else(|| "none".to_string(), |value| value.to_string()))
		.collect()
}

fn policy(overflow: Overflow) -> ArithContext {
	ArithContext {
		target: None,
		overflow,
	}
}

#[test]
fn the_none_policy_turns_an_overflowing_row_into_none_and_keeps_the_rest() {
	// Integers add in the widest type, so only int128 can overflow; the none strategies rely on a none row there.
	let left = [i128::MAX, 1];
	let right = [1i128, 1];

	let result = left
		.iter()
		.zip(&right)
		.map(|(l, r)| policy(Overflow::None).add(l, r, || Fragment::internal("add")))
		.collect();

	assert_eq!(values(result), vec!["none", "2"]);
}

#[test]
fn the_none_policy_turns_a_division_by_zero_into_none() {
	// A zero divisor must not raise under the none policy, otherwise math::div_none errors where it should not.
	let left = [10i32, 10];
	let right = [0i32, 5];

	let result = left
		.iter()
		.zip(&right)
		.map(|(l, r)| policy(Overflow::None).div(l, r, || Fragment::internal("div")))
		.collect();

	assert_eq!(values(result), vec!["none", "2"]);
}

#[test]
fn the_error_policy_raises_out_of_range_on_overflow() {
	// The default strategy must fail loudly on overflow instead of wrapping or dropping the row.
	let err = policy(Overflow::Error).add(&i128::MAX, &1i128, || Fragment::internal("add")).unwrap_err();

	assert_eq!(err.code, "NUMBER_002");
}

#[test]
fn the_saturate_and_wrap_policies_clamp_and_wrap_an_overflowing_row() {
	// math::add_saturate and math::add_wrap answer through these two policies on the shared kernel.
	let saturated = policy(Overflow::Saturate).add(&i128::MAX, &1i128, || Fragment::internal("add"));
	let wrapped = policy(Overflow::Wrap).add(&i128::MAX, &1i128, || Fragment::internal("add"));

	assert_eq!(values(vec![saturated]), vec![i128::MAX.to_string()]);
	assert_eq!(values(vec![wrapped]), vec![i128::MIN.to_string()]);
}
