// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use crate::lower::common::{
	Env, Input, Recorded, and, arith, batch, between, bool, code_of, col, column, compare, conditional, describe,
	masked, name_of, none, number, strings, text,
};

fn input() -> Input {
	batch(vec![
		col(
			"c",
			ValueType::Bool,
			vec![Value::Bool(true), Value::Bool(false), Value::Bool(true), Value::Bool(false)],
		),
		masked(
			col(
				"o",
				ValueType::Bool,
				vec![Value::Bool(true), Value::Bool(false), Value::Bool(false), Value::Bool(true)],
			),
			vec![true, false, true, true],
		),
		col("v", ValueType::Int32, vec![Value::Int32(0), Value::Int32(1), Value::Int32(2), Value::Int32(0)]),
		col(
			"s",
			ValueType::Utf8,
			vec![
				Value::Utf8("".to_string()),
				Value::Utf8("x".to_string()),
				Value::Utf8("y".to_string()),
				Value::Utf8("".to_string()),
			],
		),
		col(
			"a",
			ValueType::Int32,
			vec![Value::Int32(10), Value::Int32(20), Value::Int32(30), Value::Int32(40)],
		),
		col(
			"b",
			ValueType::Int64,
			vec![Value::Int64(100), Value::Int64(200), Value::Int64(300), Value::Int64(400)],
		),
		masked(
			col(
				"n",
				ValueType::Int32,
				vec![Value::Int32(5), Value::Int32(0), Value::Int32(20), Value::Int32(5)],
			),
			vec![true, false, true, true],
		),
	])
}

#[test]
fn every_if_shape_matches_the_old_path() {
	// Every map, extend and match over a conditional moves if the lowered field or values differ from today.
	let mut recorded = Recorded::load("every_if_shape_matches_the_old_path");
	let env = Env::new();
	let shapes = [
		conditional(column("c"), number("1"), vec![], Some(number("2"))),
		conditional(column("o"), column("a"), vec![], Some(column("a"))),
		conditional(column("c"), column("a"), vec![], None),
		conditional(column("c"), column("a"), vec![(column("o"), column("a"))], Some(column("a"))),
		conditional(column("v"), text("yes"), vec![], Some(text("no"))),
		conditional(column("s"), text("yes"), vec![], Some(text("no"))),
		conditional(column("c"), column("a"), vec![], Some(column("b"))),
		conditional(column("c"), number("1"), vec![], Some(number("300"))),
		conditional(column("c"), none(), vec![], Some(column("a"))),
		conditional(column("c"), column("a"), vec![], Some(none())),
	];
	for expression in shapes {
		let old = recorded.next();
		match env.lowered(&expression, input()) {
			Ok(lowered) if old.starts_with('"') => {
				let renamed = (name_of(&old), lowered.1, lowered.2);
				assert_eq!(describe(&Ok(renamed)), old, "{expression:?}");
			}
			Err(lowered) if !old.starts_with('"') => {
				assert_eq!(lowered.code, code_of(&old), "{expression:?}")
			}
			lowered => panic!("{expression:?}: lowered {lowered:?}, old {old}"),
		}
	}
}

#[test]
fn an_if_is_named_after_its_then_branch_whatever_the_rows_pick() {
	// The old path took the name of the first picked branch, which a plan cannot know; the then branch is fixed.
	let env = Env::new();
	let expression = conditional(column("v"), text("yes"), vec![], Some(text("no")));

	let lowered = env.lowered(&expression, input()).unwrap();

	assert_eq!(lowered.0, "\"yes\"");
}

#[test]
fn an_if_lowers_with_the_rest_of_its_expression() {
	// An if must keep the between beside it answering per row over a nullable column, never a type error.
	let env = Env::new();
	let expression = and(
		between(column("n"), number("0"), number("10")),
		conditional(column("c"), bool("true"), vec![], Some(bool("false"))),
	);

	let lowered = env.lowered(&expression, input()).unwrap();

	assert_eq!(strings(&lowered), vec!["true", "false", "false", "false"]);
}

#[test]
fn a_branch_runs_only_on_the_rows_that_pick_it() {
	// The old path ran a picked branch on the whole batch, so a guarded division by zero still raised there.
	let mut recorded = Recorded::inline(&["NUMBER_007 \"10/v\" division by zero []"]);
	let env = Env::new();
	let expression = conditional(
		compare("!=", column("v"), number("0")),
		arith("/", number("10"), column("v")),
		vec![],
		Some(arith("-", column("v"), column("v"))),
	);

	let lowered = env.lowered(&expression, input()).unwrap();

	assert_eq!(strings(&lowered), vec!["0", "10", "5", "0"]);
	assert_eq!(code_of(&recorded.next()), "NUMBER_007", "today the guard does not protect the division");
}

#[test]
fn a_branch_of_another_type_errors_even_when_no_row_picks_it() {
	// A branch type must never depend on which rows pick it, otherwise the same query fails only on some batches.
	let mut recorded = Recorded::inline(&[
		"RUNTIME_012 \"if\" conditional branches produce different columns [\"first branch yields: [a: Int32]\", \"this branch yields: [\\\"x\\\": Utf8]\"]",
	]);
	let env = Env::new();
	let never = conditional(bool("true"), column("a"), vec![], Some(text("x")));
	let sometimes = conditional(column("c"), column("a"), vec![], Some(text("x")));

	assert_eq!(env.lowered(&never, input()).unwrap_err().code, "RUNTIME_012");
	assert_eq!(env.lowered(&sometimes, input()).unwrap_err().code, "RUNTIME_012");
	assert_eq!(recorded.old(&env, &sometimes, input()).unwrap_err().code, "RUNTIME_012");
}
