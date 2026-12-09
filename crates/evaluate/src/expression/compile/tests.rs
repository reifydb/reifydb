// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	expression::{
		Expression,
		compound::{ElseIfExpression, IfExpression, MapExpression},
		constant::{CastExpression, ConstantExpression, TypeExpression},
		reference::ColumnExpression,
	},
	interface::identifier::ColumnIdentifier,
	value::{
		batch::batch,
		column::{factory, nulls::with_nulls},
	},
};
use reifydb_routine_abi::value_call::{collect_batch, split_batch};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		column_view::ColumnView,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		value_type::ValueType,
	},
};

use super::combine_bool_columns;
use crate::{
	expression::context::EvalContext,
	tree::row::{RowExpr, overlay_row},
};

fn evaluate(ctx: &EvalContext, expr: &Expression) -> Result<(FieldRef, ArrayRef), ValueError> {
	let (layout, rows) = split_batch(&ctx.batch)?;
	let bound = RowExpr::bind(expr, &layout, ctx)?;
	let rows = rows
		.iter()
		.map(|row| Ok(overlay_row([bound.eval(row, ctx.statement)?])))
		.collect::<Result<Vec<Row>, ValueError>>()?;
	let output = collect_batch(&RowLayout::overlay([(bound.name().to_string(), bound.field_type()?)])?, &rows)?;
	Ok((output.schema_ref().fields()[0].clone(), output.column(0).clone()))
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

fn bools(name: &str, data: [bool; 4]) -> (FieldRef, ArrayRef) {
	factory::bool(name, data)
}

fn ints(name: &str, data: [i32; 4]) -> (FieldRef, ArrayRef) {
	factory::int32(name, data)
}

#[test]
fn every_row_reads_its_own_index_from_the_branch_it_selected() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(
		batch(vec![
			bools("flag", [true, false, false, true]),
			ints("hi", [100, 200, 300, 400]),
			ints("lo", [1, 2, 3, 4]),
		])
		.unwrap(),
		4,
	);

	let result = evaluate(&ctx, &conditional(column("flag"), column("hi"), vec![], Some(column("lo")))).unwrap();

	assert_eq!(result.1.as_ref(), factory::int32("", [100, 2, 3, 400]).1.as_ref());
}

#[test]
fn an_else_if_chain_gives_each_row_its_first_matching_branch() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(
		batch(vec![
			bools("first", [true, false, false, false]),
			bools("second", [true, true, true, false]),
			ints("a", [10, 20, 30, 40]),
			ints("b", [1, 2, 3, 4]),
			ints("c", [-1, -2, -3, -4]),
		])
		.unwrap(),
		4,
	);

	let result = evaluate(
		&ctx,
		&conditional(column("first"), column("a"), vec![(column("second"), column("b"))], Some(column("c"))),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), factory::int32("", [10, 2, 3, -4]).1.as_ref());
}

#[test]
fn a_row_that_matches_no_branch_becomes_none() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(
		batch(vec![bools("flag", [true, false, false, true]), ints("hi", [7, 8, 9, 10])]).unwrap(),
		4,
	);

	let result = evaluate(&ctx, &conditional(column("flag"), column("hi"), vec![], None)).unwrap();

	let view = ColumnView::try_from(&result).unwrap();
	assert_eq!(result.1.len(), 4);
	assert_eq!(view.get_value(0), Value::Int32(7));
	assert!(matches!(view.get_value(1), Value::None { .. }));
	assert!(matches!(view.get_value(2), Value::None { .. }));
	assert_eq!(view.get_value(3), Value::Int32(10));
}

#[test]
fn a_branch_that_no_row_selects_is_never_evaluated() {
	let base = EvalContext::testing();
	let all_true = base
		.with_eval(batch(vec![bools("flag", [true, true, true, true]), ints("hi", [1, 2, 3, 4])]).unwrap(), 4);

	let skipped = evaluate(&all_true, &conditional(column("flag"), column("hi"), vec![], Some(uncastable())));

	assert!(skipped.is_ok(), "an else branch no row selects must not be evaluated");

	let one_false = base
		.with_eval(batch(vec![bools("flag", [true, true, false, true]), ints("hi", [1, 2, 3, 4])]).unwrap(), 4);

	let taken = evaluate(&one_false, &conditional(column("flag"), column("hi"), vec![], Some(uncastable())));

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

fn four_row_ctx(extra: Vec<(FieldRef, ArrayRef)>) -> RecordBatch {
	let mut cols = vec![bools("flag", [true, false, false, true])];
	cols.extend(extra);
	batch(cols).unwrap()
}

#[test]
fn branches_of_different_types_are_rejected_instead_of_aborting() {
	let base = EvalContext::testing();
	let ctx = base
		.with_eval(four_row_ctx(vec![ints("small", [1, 2, 3, 4]), factory::int64("wide", [5i64, 6, 7, 8])]), 4);

	let err = evaluate(&ctx, &conditional(column("flag"), column("small"), vec![], Some(column("wide"))))
		.expect_err("int32 and int64 branches must not be accepted");

	assert_eq!(err.0.code, "RUNTIME_012");
}

#[test]
fn an_optional_branch_still_pairs_with_its_bare_type() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(
		four_row_ctx(vec![
			ints("bare", [1, 2, 3, 4]),
			masked(factory::int32("opt", [9, 8, 7, 6]), vec![true, false, true, true]),
		]),
		4,
	);

	let result = evaluate(&ctx, &conditional(column("flag"), column("bare"), vec![], Some(column("opt"))))
		.expect("a bare and an optional branch of one base type must agree");

	assert_eq!(result.1.len(), 4);
}

#[test]
fn a_none_branch_widens_to_the_other_branch_type() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(four_row_ctx(vec![ints("hi", [7, 8, 9, 10])]), 4);

	let result = evaluate(&ctx, &conditional(column("flag"), column("hi"), vec![], Some(none_literal())))
		.expect("a none branch must widen to the other branch type");

	let view = ColumnView::try_from(&result).unwrap();
	assert_eq!(view.get_value(0), Value::Int32(7));
	assert!(matches!(view.get_value(1), Value::None { .. }));
}

#[test]
fn a_none_first_row_does_not_fix_the_result_type() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(
		batch(vec![bools("flag", [false, true, false, true]), ints("hi", [7, 8, 9, 10])]).unwrap(),
		4,
	);

	let result = evaluate(&ctx, &conditional(column("flag"), column("hi"), vec![], Some(none_literal())))
		.expect("a none first row must not fix the result type");

	let view = ColumnView::try_from(&result).unwrap();
	assert!(matches!(view.get_value(0), Value::None { .. }));
	assert_eq!(view.get_value(1), Value::Int32(8));
	assert!(matches!(view.get_value(2), Value::None { .. }));
	assert_eq!(view.get_value(3), Value::Int32(10));
}

#[test]
fn branches_of_different_widths_are_rejected() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(four_row_ctx(vec![ints("a", [1, 2, 3, 4]), ints("b", [10, 20, 30, 40])]), 4);

	let wide_then = evaluate(&ctx, &conditional(column("flag"), multi(["a", "b"]), vec![], Some(column("a"))))
		.expect_err("a two column branch must not pair with a one column branch");
	assert_eq!(wide_then.0.code, "RUNTIME_012");

	let wide_else = evaluate(&ctx, &conditional(column("flag"), column("a"), vec![], Some(multi(["a", "b"]))))
		.expect_err("a one column branch must not pair with a two column branch");
	assert_eq!(wide_else.0.code, "RUNTIME_012");
}

#[test]
fn a_mismatched_branch_no_row_selects_is_rejected() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(
		batch(vec![
			bools("flag", [true, true, true, true]),
			ints("small", [1, 2, 3, 4]),
			factory::int64("wide", [5i64, 6, 7, 8]),
		])
		.unwrap(),
		4,
	);

	let err = evaluate(&ctx, &conditional(column("flag"), column("small"), vec![], Some(column("wide"))))
		.expect_err("an unselected branch of another type must be rejected");

	assert_eq!(err.code, "RUNTIME_012", "expected a conditional branch mismatch, got {err:?}");
}

#[test]
fn decimal_and_float64_branches_unify_to_float64_in_either_order() {
	let base = EvalContext::testing();
	let decimals = ["10.5", "20.5", "30.5", "40.5"].map(|text| Decimal::from_str(text).unwrap());
	let ctx = base.with_eval(
		four_row_ctx(vec![
			factory::float64("f", [1.5, 2.5, 3.5, 4.5]),
			factory::decimal("d", Precision::new(3), Scale::new(1), decimals),
		]),
		4,
	);

	let float_then = evaluate(&ctx, &conditional(column("flag"), column("f"), vec![], Some(column("d"))))
		.expect("a float then branch must unify with a decimal else branch");
	let view = ColumnView::try_from(&float_then).unwrap();
	assert_eq!(*view.get_type().inner_type(), ValueType::Float64);
	assert_eq!(view.get_value(0), Value::float64(1.5));
	assert_eq!(view.get_value(1), Value::float64(20.5));
	assert_eq!(view.get_value(2), Value::float64(30.5));
	assert_eq!(view.get_value(3), Value::float64(4.5));

	let decimal_then = evaluate(&ctx, &conditional(column("flag"), column("d"), vec![], Some(column("f"))))
		.expect("a decimal then branch must unify with a float else branch");
	let view = ColumnView::try_from(&decimal_then).unwrap();
	assert_eq!(*view.get_type().inner_type(), ValueType::Float64);
	assert_eq!(view.get_value(0), Value::float64(10.5));
	assert_eq!(view.get_value(1), Value::float64(2.5));
	assert_eq!(view.get_value(2), Value::float64(3.5));
	assert_eq!(view.get_value(3), Value::float64(40.5));
}

#[test]
fn a_multi_column_value_in_a_single_column_slot_is_rejected() {
	let base = EvalContext::testing();
	let ctx = base.with_eval(four_row_ctx(vec![ints("a", [1, 2, 3, 4]), ints("b", [10, 20, 30, 40])]), 4);

	let err = evaluate(&ctx, &multi(["a", "b"])).expect_err("a two column value must not be truncated");

	assert_eq!(err.0.code, "RUNTIME_010");
}

#[test]
fn combining_boolean_columns_of_different_lengths_is_an_error() {
	let left = factory::bool("l", [true, true, false]);
	let right = factory::bool("r", [true, false]);

	let result = combine_bool_columns(left, right, Fragment::internal("and"), |l, r| l && r);

	assert!(result.is_err(), "a right side shorter than the left must be an error, got {:?}", result.map(|c| c.1));
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
