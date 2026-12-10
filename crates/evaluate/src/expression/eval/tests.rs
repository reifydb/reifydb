// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::expression::{
	Expression,
	compound::{PrefixExpression, PrefixOperator},
	constant::{CastExpression, ConstantExpression, TypeExpression},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	expression::context::EvalContext,
	tree::row::{RowExpr, overlay_row},
};

fn evaluate(ctx: &EvalContext, expr: &Expression) -> Result<(FieldType, Vec<Value>), ValueError> {
	let layout = RowLayout::default();
	let rows = [overlay_row([])];
	let bound = RowExpr::bind(expr, &layout, ctx)?;
	let values =
		rows.iter().map(|row| bound.eval(row, ctx.statement)).collect::<Result<Vec<Value>, ValueError>>()?;
	Ok((bound.field_type()?, values))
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::Int32(42)]);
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::Int32(-42)]);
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::Int8(-128)]);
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::float64(4.2)]);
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::float32(4.2_f32)]);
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::float32(-1.1_f32)]);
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::float64(-1.1)]);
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	assert_eq!(result.1, vec![Value::Bool(false)]);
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
				optional: false,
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
				optional: false,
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
				optional: false,
				constraint: None,
			},
		}),
	)
	.unwrap();

	if let [Value::Decimal(value)] = result.1.as_slice() {
		assert_eq!(value.to_string(), "123.4567890000");
	} else {
		panic!("Expected Decimal column data");
	}
}
