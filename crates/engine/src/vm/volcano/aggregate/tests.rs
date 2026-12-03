// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::{
		Expression,
		constant::ConstantExpression,
		reference::{CallExpression, ColumnExpression, IdentExpression},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_routine_abi::{LiteralArgument, LiteralKind, literal_arguments::LiteralArguments};
use reifydb_value::fragment::{Fragment, StatementColumn, StatementLine};

use super::parse::literal_arguments;

fn call(args: Vec<Expression>) -> CallExpression {
	CallExpression {
		func: IdentExpression(Fragment::internal("stats::digest")),
		args,
		fragment: Fragment::internal("stats::digest"),
		full_fragment: Fragment::internal("stats::digest"),
	}
}

fn column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("t")),
		name: Fragment::internal(name),
	}))
}

fn located(text: &str, column: u32) -> Fragment {
	Fragment::Statement {
		text: Arc::from(text),
		line: StatementLine(1),
		column: StatementColumn(column),
	}
}

fn number(text: &str, column: u32) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: located(text, column),
	})
}

#[test]
fn a_number_literal_reaches_the_accumulator_with_its_source_text_and_location() {
	let literals = literal_arguments(&call(vec![column("x"), number("0.010", 24)]), LiteralArguments::new(1))
		.expect("one literal must fit one literal slot");

	assert_eq!(
		literals,
		vec![LiteralArgument {
			kind: LiteralKind::Number,
			fragment: located("0.010", 24),
		}],
		"the literal must keep its kind, its exact text and its location"
	);
}

#[test]
fn a_text_literal_is_passed_as_text_not_as_a_number() {
	let text = Expression::Constant(ConstantExpression::Text {
		fragment: located("0.01", 24),
	});

	let literals = literal_arguments(&call(vec![column("x"), text]), LiteralArguments::new(1))
		.expect("one literal must fit one literal slot");

	assert_eq!(literals.len(), 1, "exactly one literal argument must be passed");
	assert_eq!(literals[0].kind, LiteralKind::Text, "a text literal must keep its text kind");
}

#[test]
fn a_column_as_a_literal_argument_reports_aggregate_010() {
	let err = literal_arguments(&call(vec![column("x"), column("acc")]), LiteralArguments::new(1)).unwrap_err();

	assert_eq!(err.0.code, "AGGREGATE_010", "a column as a literal argument must report AGGREGATE_010");
	assert_eq!(err.0.fragment.text(), "acc", "the error must point at the offending argument");
}

#[test]
fn arguments_beyond_the_literal_slots_report_too_many_arguments_before_the_literal_check() {
	let over_one_slot =
		literal_arguments(&call(vec![column("x"), column("y"), column("z")]), LiteralArguments::new(1))
			.unwrap_err();
	let over_no_slot =
		literal_arguments(&call(vec![column("x"), column("y")]), LiteralArguments::new(0)).unwrap_err();

	assert_eq!(over_one_slot.0.code, "FUNCTION_003", "three arguments over one literal slot is too many");
	assert!(
		over_one_slot.0.message.contains("at most 2 arguments"),
		"the reported limit must count the literal slot, got: {}",
		over_one_slot.0.message
	);
	assert_eq!(over_no_slot.0.code, "FUNCTION_003", "a second argument with no literal slot is too many");
	assert!(
		over_no_slot.0.message.contains("at most 1 argument,"),
		"the limit message for plain aggregates must stay unchanged, got: {}",
		over_no_slot.0.message
	);
}
