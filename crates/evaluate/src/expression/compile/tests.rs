// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	expression::{
		Expression,
		compound::{ElseIfExpression, IfExpression, MapExpression},
		constant::{CastExpression, ConstantExpression, TypeExpression},
		reference::ColumnExpression,
	},
	interface::identifier::ColumnIdentifier,
	value::rows::typed_column,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::{expression::context::EvalContext, tree::row::RowExpr};

type Column = (String, TypeSpec, Vec<Value>);

struct Input {
	layout: RowLayout,
	rows: Vec<Row>,
}

fn input(columns: Vec<Column>) -> Input {
	let layout = RowLayout::overlay(columns.iter().map(|(name, ty, _)| {
		(
			name.clone(),
			FieldType {
				optional: ty.optional,
				..FieldType::from(ty.value_type.clone())
			},
		)
	}))
	.unwrap();
	let count = columns.first().map_or(0, |(_, _, values)| values.len());
	let rows = (0..count)
		.map(|row| {
			Row::new(Default::default(), columns.iter().map(|(_, _, values)| values[row].clone()).collect())
		})
		.collect();
	Input {
		layout,
		rows,
	}
}

fn evaluate(ctx: &EvalContext, input: &Input, expr: &Expression) -> Result<(FieldType, Vec<Value>), ValueError> {
	let bound = RowExpr::bind(expr, &input.layout, ctx)?;
	let values = input
		.rows
		.iter()
		.map(|row| bound.eval(row, ctx.statement))
		.collect::<Result<Vec<Value>, ValueError>>()?;
	Ok((bound.field_type()?, values))
}

fn collected_type(result: &(FieldType, Vec<Value>)) -> ValueType {
	let declared = TypeSpec {
		value_type: result.0.value_type.clone(),
		optional: result.0.optional,
	};
	let (field_type, _) = typed_column(
		Some(declared),
		result.1.clone(),
		&|| Fragment::internal("none"),
		|row, expected, found| panic!("row {row} holds a {found} value, the column is {expected}"),
	)
	.unwrap();
	field_type.value_type
}

fn column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier::with_alias(
		Fragment::internal("t"),
		Fragment::internal(name),
	)))
}

fn uncastable() -> Expression {
	Expression::Cast(CastExpression {
		fragment: Fragment::testing_empty(),
		expression: Box::new(Expression::Constant(ConstantExpression::Text {
			fragment: Fragment::internal("not-a-number"),
		})),
		to: TypeExpression {
			fragment: Fragment::testing_empty(),
			ty: ValueType::Int32,
			optional: false,
			constraint: None,
		},
	})
}

fn conditional(
	condition: Expression,
	then_expr: Expression,
	else_ifs: Vec<(Expression, Expression)>,
	else_expr: Option<Expression>,
) -> Expression {
	Expression::If(IfExpression {
		condition: Box::new(condition),
		then_expr: Box::new(then_expr),
		else_ifs: else_ifs
			.into_iter()
			.map(|(condition, then_expr)| ElseIfExpression {
				condition: Box::new(condition),
				then_expr: Box::new(then_expr),
				fragment: Fragment::testing_empty(),
			})
			.collect(),
		else_expr: else_expr.map(Box::new),
		fragment: Fragment::testing_empty(),
	})
}

fn bools(name: &str, data: [bool; 4]) -> Column {
	(name.to_string(), TypeSpec::bare(ValueType::Bool), data.map(Value::Bool).to_vec())
}

fn ints(name: &str, data: [i32; 4]) -> Column {
	(name.to_string(), TypeSpec::bare(ValueType::Int32), data.map(Value::Int32).to_vec())
}

#[test]
fn every_row_reads_its_own_index_from_the_branch_it_selected() {
	let base = EvalContext::testing();
	let ctx = input(vec![
		bools("flag", [true, false, false, true]),
		ints("hi", [100, 200, 300, 400]),
		ints("lo", [1, 2, 3, 4]),
	]);

	let result =
		evaluate(&base, &ctx, &conditional(column("flag"), column("hi"), vec![], Some(column("lo")))).unwrap();

	assert_eq!(result.1, [100, 2, 3, 400].map(Value::Int32).to_vec());
}

#[test]
fn an_else_if_chain_gives_each_row_its_first_matching_branch() {
	let base = EvalContext::testing();
	let ctx = input(vec![
		bools("first", [true, false, false, false]),
		bools("second", [true, true, true, false]),
		ints("a", [10, 20, 30, 40]),
		ints("b", [1, 2, 3, 4]),
		ints("c", [-1, -2, -3, -4]),
	]);

	let result = evaluate(
		&base,
		&ctx,
		&conditional(column("first"), column("a"), vec![(column("second"), column("b"))], Some(column("c"))),
	)
	.unwrap();

	assert_eq!(result.1, [10, 2, 3, -4].map(Value::Int32).to_vec());
}

#[test]
fn a_row_that_matches_no_branch_becomes_none() {
	let base = EvalContext::testing();
	let ctx = input(vec![bools("flag", [true, false, false, true]), ints("hi", [7, 8, 9, 10])]);

	let result = evaluate(&base, &ctx, &conditional(column("flag"), column("hi"), vec![], None)).unwrap();

	let view = &result.1;
	assert_eq!(result.1.len(), 4);
	assert_eq!(view[0], Value::Int32(7));
	assert!(matches!(view[1], Value::None { .. }));
	assert!(matches!(view[2], Value::None { .. }));
	assert_eq!(view[3], Value::Int32(10));
}

#[test]
fn a_branch_that_no_row_selects_is_never_evaluated() {
	let base = EvalContext::testing();
	let all_true = input(vec![bools("flag", [true, true, true, true]), ints("hi", [1, 2, 3, 4])]);

	let skipped =
		evaluate(&base, &all_true, &conditional(column("flag"), column("hi"), vec![], Some(uncastable())));

	assert!(skipped.is_ok(), "an else branch no row selects must not be evaluated");

	let one_false = input(vec![bools("flag", [true, true, false, true]), ints("hi", [1, 2, 3, 4])]);

	let taken = evaluate(&base, &one_false, &conditional(column("flag"), column("hi"), vec![], Some(uncastable())));

	assert!(taken.is_err(), "the branch must really fail when a row selects it, or the case above is vacuous");
}

fn multi(names: [&str; 2]) -> Expression {
	Expression::Map(MapExpression {
		expressions: names.iter().map(|name| column(name)).collect(),
		fragment: Fragment::testing_empty(),
	})
}

fn none_literal() -> Expression {
	Expression::Constant(ConstantExpression::None {
		fragment: Fragment::testing_empty(),
	})
}

fn four_row_ctx(extra: Vec<Column>) -> Input {
	let mut cols = vec![bools("flag", [true, false, false, true])];
	cols.extend(extra);
	input(cols)
}

#[test]
fn branches_of_different_types_are_rejected_instead_of_aborting() {
	let base = EvalContext::testing();
	let ctx = four_row_ctx(vec![
		ints("small", [1, 2, 3, 4]),
		("wide".to_string(), TypeSpec::bare(ValueType::Int64), [5i64, 6, 7, 8].map(Value::Int64).to_vec()),
	]);

	let err = evaluate(&base, &ctx, &conditional(column("flag"), column("small"), vec![], Some(column("wide"))))
		.expect_err("int32 and int64 branches must not be accepted");

	assert_eq!(err.0.code, "RUNTIME_012");
}

#[test]
fn an_optional_branch_still_pairs_with_its_bare_type() {
	let base = EvalContext::testing();
	let ctx = four_row_ctx(vec![
		ints("bare", [1, 2, 3, 4]),
		masked(ints("opt", [9, 8, 7, 6]), vec![true, false, true, true]),
	]);

	let result = evaluate(&base, &ctx, &conditional(column("flag"), column("bare"), vec![], Some(column("opt"))))
		.expect("a bare and an optional branch of one base type must agree");

	assert_eq!(result.1.len(), 4);
}

#[test]
fn a_none_branch_widens_to_the_other_branch_type() {
	let base = EvalContext::testing();
	let ctx = four_row_ctx(vec![ints("hi", [7, 8, 9, 10])]);

	let result = evaluate(&base, &ctx, &conditional(column("flag"), column("hi"), vec![], Some(none_literal())))
		.expect("a none branch must widen to the other branch type");

	let view = &result.1;
	assert_eq!(view[0], Value::Int32(7));
	assert!(matches!(view[1], Value::None { .. }));
}

#[test]
fn a_none_first_row_does_not_fix_the_result_type() {
	let base = EvalContext::testing();
	let ctx = input(vec![bools("flag", [false, true, false, true]), ints("hi", [7, 8, 9, 10])]);

	let result = evaluate(&base, &ctx, &conditional(column("flag"), column("hi"), vec![], Some(none_literal())))
		.expect("a none first row must not fix the result type");

	let view = &result.1;
	assert!(matches!(view[0], Value::None { .. }));
	assert_eq!(view[1], Value::Int32(8));
	assert!(matches!(view[2], Value::None { .. }));
	assert_eq!(view[3], Value::Int32(10));
}

#[test]
fn branches_of_different_widths_are_rejected() {
	let base = EvalContext::testing();
	let ctx = four_row_ctx(vec![ints("a", [1, 2, 3, 4]), ints("b", [10, 20, 30, 40])]);

	let wide_then =
		evaluate(&base, &ctx, &conditional(column("flag"), multi(["a", "b"]), vec![], Some(column("a"))))
			.expect_err("a two column branch must not pair with a one column branch");
	assert_eq!(wide_then.0.code, "RUNTIME_012");

	let wide_else =
		evaluate(&base, &ctx, &conditional(column("flag"), column("a"), vec![], Some(multi(["a", "b"]))))
			.expect_err("a one column branch must not pair with a two column branch");
	assert_eq!(wide_else.0.code, "RUNTIME_012");
}

#[test]
fn a_mismatched_branch_no_row_selects_is_rejected() {
	let base = EvalContext::testing();
	let ctx = input(vec![
		bools("flag", [true, true, true, true]),
		ints("small", [1, 2, 3, 4]),
		("wide".to_string(), TypeSpec::bare(ValueType::Int64), [5i64, 6, 7, 8].map(Value::Int64).to_vec()),
	]);

	let err = evaluate(&base, &ctx, &conditional(column("flag"), column("small"), vec![], Some(column("wide"))))
		.expect_err("an unselected branch of another type must be rejected");

	assert_eq!(err.code, "RUNTIME_012", "expected a conditional branch mismatch, got {err:?}");
}

#[test]
fn decimal_and_float64_branches_unify_to_float64_in_either_order() {
	let base = EvalContext::testing();
	let decimals = ["10.5", "20.5", "30.5", "40.5"].map(|text| Decimal::from_str(text).unwrap());
	let ctx = four_row_ctx(vec![
		(
			"f".to_string(),
			TypeSpec::bare(ValueType::Float64),
			[1.5, 2.5, 3.5, 4.5].map(Value::float64).to_vec(),
		),
		(
			"d".to_string(),
			TypeSpec::bare(ValueType::decimal(Precision::new(3), Scale::new(1))),
			decimals.map(Value::Decimal).to_vec(),
		),
	]);

	let float_then = evaluate(&base, &ctx, &conditional(column("flag"), column("f"), vec![], Some(column("d"))))
		.expect("a float then branch must unify with a decimal else branch");
	let view = &float_then.1;
	assert_eq!(collected_type(&float_then), ValueType::Float64);
	assert_eq!(view[0], Value::float64(1.5));
	assert_eq!(view[1], Value::float64(20.5));
	assert_eq!(view[2], Value::float64(30.5));
	assert_eq!(view[3], Value::float64(4.5));

	let decimal_then = evaluate(&base, &ctx, &conditional(column("flag"), column("d"), vec![], Some(column("f"))))
		.expect("a decimal then branch must unify with a float else branch");
	let view = &decimal_then.1;
	assert_eq!(collected_type(&decimal_then), ValueType::Float64);
	assert_eq!(view[0], Value::float64(10.5));
	assert_eq!(view[1], Value::float64(2.5));
	assert_eq!(view[2], Value::float64(3.5));
	assert_eq!(view[3], Value::float64(40.5));
}

#[test]
fn a_multi_column_value_in_a_single_column_slot_is_rejected() {
	let base = EvalContext::testing();
	let ctx = four_row_ctx(vec![ints("a", [1, 2, 3, 4]), ints("b", [10, 20, 30, 40])]);

	let err = evaluate(&base, &ctx, &multi(["a", "b"])).expect_err("a two column value must not be truncated");

	assert_eq!(err.0.code, "RUNTIME_010");
}

fn masked(column: Column, bitvec: Vec<bool>) -> Column {
	let (name, ty, values) = column;
	match bitvec.contains(&false) {
		true => {
			let values = values
				.into_iter()
				.zip(bitvec)
				.map(|(value, defined)| match defined {
					true => value,
					false => Value::none_of(ty.value_type.clone()),
				})
				.collect();
			(name, TypeSpec::optional(ty.value_type), values)
		}
		false => (name, ty, values),
	}
}
