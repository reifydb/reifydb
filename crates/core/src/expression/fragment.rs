// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
use reifydb_value::{
	error::ValueError,
	fragment::{Fragment, LazyFragment},
	value::{
		Value,
		boolean::parse::parse_bool,
		decimal::parse::parse_decimal,
		number::parse::{parse_primitive_int, parse_primitive_uint},
		temporal::parse::duration::parse_duration,
	},
};

use crate::expression::{
	Expression,
	binary::{AddExpression, DivExpression, MulExpression, RemExpression, SubExpression},
	constant::{CastExpression, ConstantExpression},
	reference::ParameterExpression,
};

pub struct ExpressionFragment<'expression> {
	expression: &'expression Expression,
}

impl Expression {
	pub fn lazy_fragment(&self) -> ExpressionFragment<'_> {
		ExpressionFragment {
			expression: self,
		}
	}
}

impl LazyFragment for ExpressionFragment<'_> {
	fn fragment(&self) -> Fragment {
		match self.expression {
			Expression::AccessSource(expr) => expr.full_fragment_owned(),
			Expression::Alias(expr) => expr.expression.full_fragment_owned(),
			Expression::Cast(CastExpression {
				expression: expr,
				..
			}) => expr.full_fragment_owned(),
			Expression::Constant(expr) => match expr {
				ConstantExpression::None {
					fragment,
				}
				| ConstantExpression::Bool {
					fragment,
				}
				| ConstantExpression::Number {
					fragment,
				}
				| ConstantExpression::Temporal {
					fragment,
				}
				| ConstantExpression::Duration {
					fragment,
				}
				| ConstantExpression::Text {
					fragment,
				} => fragment.clone(),
			},
			Expression::Column(expr) => expr.full_fragment_owned(),

			Expression::Add(expr) => expr.full_fragment_owned(),
			Expression::Sub(expr) => expr.full_fragment_owned(),
			Expression::GreaterThan(expr) => expr.full_fragment_owned(),
			Expression::GreaterThanEqual(expr) => expr.full_fragment_owned(),
			Expression::LessThan(expr) => expr.full_fragment_owned(),
			Expression::LessThanEqual(expr) => expr.full_fragment_owned(),
			Expression::Equal(expr) => expr.full_fragment_owned(),
			Expression::NotEqual(expr) => expr.full_fragment_owned(),
			Expression::Between(expr) => expr.full_fragment_owned(),
			Expression::And(expr) => expr.full_fragment_owned(),
			Expression::Or(expr) => expr.full_fragment_owned(),
			Expression::Xor(expr) => expr.full_fragment_owned(),

			Expression::Mul(expr) => expr.full_fragment_owned(),
			Expression::Div(expr) => expr.full_fragment_owned(),
			Expression::Rem(expr) => expr.full_fragment_owned(),

			Expression::Tuple(expr) => {
				let fragments =
					expr.expressions.iter().map(|e| e.full_fragment_owned()).collect::<Vec<_>>();
				Fragment::merge_all(fragments)
			}
			Expression::List(expr) => {
				let fragments =
					expr.expressions.iter().map(|e| e.full_fragment_owned()).collect::<Vec<_>>();
				Fragment::merge_all(fragments)
			}
			Expression::Type(expr) => expr.fragment.clone(),

			Expression::Prefix(expr) => expr.full_fragment_owned(),

			Expression::Call(expr) => expr.full_fragment_owned(),
			Expression::Parameter(param) => match param {
				ParameterExpression::Ordinal {
					fragment,
					..
				} => fragment.clone(),
				ParameterExpression::Named {
					fragment,
				} => fragment.clone(),
			},
			Expression::Variable(var) => var.fragment.clone(),
			Expression::If(if_expr) => if_expr.full_fragment_owned(),
			Expression::Map(map_expr) => map_expr.fragment.clone(),
			Expression::Extend(extend_expr) => extend_expr.fragment.clone(),
			Expression::In(in_expr) => in_expr.fragment.clone(),
			Expression::Contains(contains_expr) => contains_expr.fragment.clone(),
			Expression::Record(record) => record.fragment.clone(),
			Expression::IsVariant(e) => e.fragment.clone(),
			Expression::FieldAccess(expr) => expr.full_fragment_owned(),
		}
	}
}

impl AddExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		Fragment::merge_all([
			self.left.full_fragment_owned(),
			self.fragment.clone(),
			self.right.full_fragment_owned(),
		])
	}
}

impl ConstantExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		match self {
			ConstantExpression::None {
				fragment,
			} => fragment.clone(),
			ConstantExpression::Bool {
				fragment,
			} => fragment.clone(),
			ConstantExpression::Number {
				fragment,
			} => fragment.clone(),
			ConstantExpression::Temporal {
				fragment,
			} => fragment.clone(),
			ConstantExpression::Duration {
				fragment,
			} => fragment.clone(),
			ConstantExpression::Text {
				fragment,
			} => fragment.clone(),
		}
	}

	pub fn to_value(&self) -> Result<Value, ValueError> {
		Ok(match self {
			ConstantExpression::None {
				..
			} => Value::none(),
			ConstantExpression::Bool {
				fragment,
			} => Value::Bool(parse_bool(fragment.clone())?),
			ConstantExpression::Number {
				fragment,
			} => Self::parse_number(fragment)?,
			ConstantExpression::Text {
				fragment,
			} => Value::Utf8(fragment.text().to_string()),
			ConstantExpression::Temporal {
				fragment,
			} => Value::Utf8(fragment.text().to_string()),
			ConstantExpression::Duration {
				fragment,
			} => Value::Duration(parse_duration(fragment.clone())?),
		})
	}

	fn parse_number(fragment: &Fragment) -> Result<Value, ValueError> {
		let text = fragment.text();
		if text.contains('.') || text.contains('e') || text.contains('E') {
			return Ok(Value::Decimal(parse_decimal(fragment.clone())?));
		}
		parse_primitive_int::<i8>(fragment.clone())
			.map(Value::Int8)
			.or_else(|_| parse_primitive_int::<i16>(fragment.clone()).map(Value::Int16))
			.or_else(|_| parse_primitive_int::<i32>(fragment.clone()).map(Value::Int32))
			.or_else(|_| parse_primitive_int::<i64>(fragment.clone()).map(Value::Int64))
			.or_else(|_| parse_primitive_int::<i128>(fragment.clone()).map(Value::Int128))
			.or_else(|_| parse_primitive_uint::<u128>(fragment.clone()).map(Value::Uint128))
			.or_else(|_| parse_decimal(fragment.clone()).map(Value::Decimal))
	}
}

impl SubExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		Fragment::merge_all([
			self.left.full_fragment_owned(),
			self.fragment.clone(),
			self.right.full_fragment_owned(),
		])
	}
}

impl MulExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		Fragment::merge_all([
			self.left.full_fragment_owned(),
			self.fragment.clone(),
			self.right.full_fragment_owned(),
		])
	}
}

impl DivExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		Fragment::merge_all([
			self.left.full_fragment_owned(),
			self.fragment.clone(),
			self.right.full_fragment_owned(),
		])
	}
}

impl RemExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		Fragment::merge_all([
			self.left.full_fragment_owned(),
			self.fragment.clone(),
			self.right.full_fragment_owned(),
		])
	}
}

impl Expression {
	pub fn full_fragment_owned(&self) -> Fragment {
		self.lazy_fragment().fragment()
	}
}
