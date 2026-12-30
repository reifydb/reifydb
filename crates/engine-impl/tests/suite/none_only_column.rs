// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::{
	params::Params,
	value::{Value, value_type::ValueType},
};

const ROWS: &str = "from [{ v: none }]";

fn run(rql: &str) -> Result<Vec<Vec<Value>>, String> {
	let result = TestEngine::new().inner().query_as(TestEngine::identity(), rql, Params::None);
	match result.error {
		Some(error) => Err(error.0.code.clone()),
		None => Ok(result
			.result_sets
			.last()
			.map(|result_set| {
				result_set.rows.iter().map(|row| result_set.layout.values(row).to_vec()).collect()
			})
			.unwrap_or_default()),
	}
}

fn mapped(expression: &str) -> Value {
	let rql = format!("{ROWS} map {{ a: {expression} }}");
	run(&rql).unwrap_or_else(|code| panic!("{rql} failed with {code}"))[0][0].clone()
}

#[test]
fn an_operator_on_a_none_only_column_answers_like_the_same_operator_on_a_plain_none() {
	// The column and the literal are the same none, otherwise moving it into a row changes the answer or crashes.
	for template in [
		"{} and true",
		"{} and false",
		"{} or true",
		"{} or false",
		"{} xor true",
		"true and {}",
		"not {}",
		"{} and {}",
		"{} == true",
		"{} != 1",
		"{} > 1",
		"{} + 1",
		"1 - {}",
		"-{}",
		"{} between 1 and 2",
		"{} in [1, 2]",
	] {
		assert_eq!(mapped(&template.replace("{}", "v")), mapped(&template.replace("{}", "none")), "{template}");
	}
}

#[test]
fn three_valued_logic_holds_on_a_none_only_column() {
	// A certain answer must win over none, and an uncertain one must stay none.
	assert_eq!(mapped("v and false"), Value::Bool(false));
	assert_eq!(mapped("v or true"), Value::Bool(true));
	assert_eq!(mapped("v and true"), Value::none_of(ValueType::Bool));
	assert_eq!(mapped("not v"), Value::none_of(ValueType::Bool));
}

#[test]
fn a_filter_on_a_none_only_column_drops_the_row_behind_every_operator() {
	// The mark must survive every step below, otherwise the crash returns one step later.
	for source in [
		"from [{ v: none }]",
		"from [{ w: none }] map { v: w }",
		"from [{ w: 1 }] extend { v: none }",
		"let $r = from [{ v: none }]; from $r",
		"let $f = () { from [{ v: none }] }; let $r = $f(); from $r",
		"from [{ v: none, k: 1 }] inner join { from [{ k: 1 }] } as o using (k, o.k)",
	] {
		let kept = run(&format!("{source} filter {{ v and true }}"));
		assert_eq!(kept, Ok(Vec::new()), "{source}");
	}
}

#[test]
fn a_logical_operator_on_a_value_that_is_never_a_boolean_is_refused() {
	// Any user can write this, so it must be an error and never a panic that stops the process.
	for (operator, code) in [("and", "OPERATOR_030"), ("or", "OPERATOR_031"), ("xor", "OPERATOR_032")] {
		for value in ["[1]", "{ x: 1 }", "blob::utf8(\"x\")", "identity::id()"] {
			for rql in [
				format!("map {{ a: {value} {operator} true }}"),
				format!("map {{ a: true {operator} {value} }}"),
			] {
				assert_eq!(run(&rql), Err(code.to_string()), "{rql}");
			}
		}
	}
}
