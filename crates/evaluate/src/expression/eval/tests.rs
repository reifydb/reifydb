// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	expression::{
		Expression,
		compound::{PrefixExpression, PrefixOperator},
		constant::{CastExpression, ConstantExpression, TypeExpression},
	},
	value::column::factory::{bool, float32, float64, int8, int32},
};
use reifydb_routine_abi::value_call::{collect_batch, split_batch};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		column_view::{ColumnView, ViewData},
		container::decimal_array::{decimal_at, decimals},
		value_type::ValueType,
	},
};

use crate::{
	expression::context::EvalContext,
	tree::row::{RowExpr, overlay_row},
};

fn evaluate(ctx: &EvalContext, expr: &Expression) -> Result<(FieldRef, ArrayRef), ValueError> {
	let (layout, rows) = split_batch(&ctx.batch)?;
	let rows = match ctx.batch.num_columns() {
		0 => (0..ctx.row_count).map(|_| overlay_row([])).collect(),
		_ => rows,
	};
	let bound = RowExpr::bind(expr, &layout, ctx)?;
	let rows = rows
		.iter()
		.map(|row| Ok(overlay_row([bound.eval(row, ctx.statement)?])))
		.collect::<Result<Vec<Row>, ValueError>>()?;
	let output = collect_batch(&RowLayout::overlay([(bound.name().to_string(), bound.field_type()?)])?, &rows)?;
	Ok((output.schema_ref().fields()[0].clone(), output.column(0).clone()))
}

#[test]
fn test_cast_integer() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Number {
				fragment: Fragment::internal("42"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Int32,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), int32("", [42]).1.as_ref());
}

#[test]
fn test_cast_negative_integer() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Prefix(PrefixExpression {
				operator: PrefixOperator::Minus(Fragment::testing_empty()),
				expression: Box::new(Expression::Constant(ConstantExpression::Number {
					fragment: Fragment::internal("42"),
				})),
				fragment: Fragment::testing_empty(),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Int32,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), int32("", [-42]).1.as_ref());
}

#[test]
fn test_cast_negative_min() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Prefix(PrefixExpression {
				operator: PrefixOperator::Minus(Fragment::testing_empty()),
				expression: Box::new(Expression::Constant(ConstantExpression::Number {
					fragment: Fragment::internal("128"),
				})),
				fragment: Fragment::testing_empty(),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Int8,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), int8("", [-128]).1.as_ref());
}

#[test]
fn test_cast_float_8() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Number {
				fragment: Fragment::internal("4.2"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Float64,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), float64("", [4.2]).1.as_ref());
}

#[test]
fn test_cast_float_4() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Number {
				fragment: Fragment::internal("4.2"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Float32,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), float32("", [4.2]).1.as_ref());
}

#[test]
fn test_cast_negative_float_4() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Number {
				fragment: Fragment::internal("-1.1"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Float32,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), float32("", [-1.1]).1.as_ref());
}

#[test]
fn test_cast_negative_float_8() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Number {
				fragment: Fragment::internal("-1.1"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Float64,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), float64("", [-1.1]).1.as_ref());
}

#[test]
fn test_cast_string_to_bool() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Text {
				fragment: Fragment::internal("0"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Bool,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1.as_ref(), bool("", [false]).1.as_ref());
}

#[test]
fn test_cast_string_neg_one_to_bool_should_fail() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Text {
				fragment: Fragment::internal("-1"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Bool,
				constraint: None,
			},
		}),
	);

	assert!(result.is_err());

	let err = result.unwrap_err();
	let diagnostic = err.0;
	assert_eq!(diagnostic.code, "CAST_004");
	assert!(diagnostic.cause.is_some());
	let cause = diagnostic.cause.unwrap();
	assert_eq!(cause.code, "BOOLEAN_003");
}

#[test]
fn test_cast_boolean_to_date_should_fail() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Bool {
				fragment: Fragment::internal("true"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::Date,
				constraint: None,
			},
		}),
	);

	assert!(result.is_err());

	let err = result.unwrap_err();
	let diagnostic = err.0;
	assert_eq!(diagnostic.code, "CAST_001");
}

#[test]
fn test_cast_text_to_decimal() {
	let ctx = EvalContext::testing();
	let result = evaluate(
		&ctx,
		&Expression::Cast(CastExpression {
			fragment: Fragment::testing_empty(),
			expression: Box::new(Expression::Constant(ConstantExpression::Text {
				fragment: Fragment::internal("123.456789"),
			})),
			to: TypeExpression {
				fragment: Fragment::testing_empty(),
				ty: ValueType::DECIMAL,
				constraint: None,
			},
		}),
	)
	.unwrap();

	if let ViewData::Decimal(container) = &ColumnView::try_from(&result).unwrap().data {
		assert_eq!(container.len(), 1);
		assert!(decimal_at(container, 0).is_some());
		let value = &decimals(container)[0];
		assert_eq!(value.to_string(), "123.4567890000");
	} else {
		panic!("Expected Decimal column data");
	}
}
