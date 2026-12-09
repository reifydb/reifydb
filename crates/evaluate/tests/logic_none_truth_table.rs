// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[allow(dead_code)]
#[path = "lower/common.rs"]
mod common;

use common::{Column, Env, Output, and, batch, col, column, not, or, strings, xor};
use reifydb_core::expression::Expression;
use reifydb_value::value::{Value, value_type::ValueType};

fn bools(name: &str, values: &[bool]) -> Column {
	col(name, ValueType::Bool, values.iter().map(|v| Value::Bool(*v)).collect())
}

fn optional_bools(name: &str, values: &[Option<bool>]) -> Column {
	let values = values
		.iter()
		.map(|v| match v {
			Some(v) => Value::Bool(*v),
			None => Value::none_of(ValueType::Bool),
		})
		.collect();
	col(name, ValueType::Option(Box::new(ValueType::Bool)), values)
}

fn logic_ops() -> [fn(Expression, Expression) -> Expression; 3] {
	[and, or, xor]
}

fn negated(input: Column) -> Output {
	Env::new().lowered(&not(column("v")), batch(vec![input])).unwrap()
}

#[test]
fn a_logical_op_over_two_non_nullable_columns_answers_a_non_nullable_column() {
	// A spurious optional flag would change the declared type to an option and the wire bytes with it.
	for op in logic_ops() {
		let input = batch(vec![bools("l", &[true, false]), bools("r", &[false, false])]);

		let result = Env::new().lowered(&op(column("l"), column("r")), input).unwrap();

		assert_eq!(result.1.value_type, Some(ValueType::Bool));
	}
}

#[test]
fn a_logical_op_where_one_side_is_nullable_with_no_none_rows_answers_a_nullable_column() {
	// An optional input with no none rows must still declare an optional output, otherwise the column drops its option type.
	for op in logic_ops() {
		let input = batch(vec![optional_bools("l", &[Some(true), Some(false)]), bools("r", &[true, true])]);

		let result = Env::new().lowered(&op(column("l"), column("r")), input).unwrap();

		assert_eq!(result.1.value_type, Some(ValueType::Option(Box::new(ValueType::Bool))));
	}
}

#[test]
fn not_of_a_none_row_is_none_and_keeps_the_column_nullable() {
	// Dropping the none would turn a none row into a concrete true or false.
	let result = negated(optional_bools("v", &[Some(true), Some(false), None]));

	assert_eq!(result.1.value_type, Some(ValueType::Option(Box::new(ValueType::Bool))));
	assert_eq!(strings(&result), vec!["false", "true", "none"]);
}

#[test]
fn not_of_a_non_nullable_column_answers_a_non_nullable_column() {
	// An optional flag attached where there was none changes the declared type to an option.
	let result = negated(bools("v", &[true, false]));

	assert_eq!(result.1.value_type, Some(ValueType::Bool));
	assert_eq!(strings(&result), vec!["false", "true"]);
}
