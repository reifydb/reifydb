// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::{
	Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, DivExpression, EqExpression, GreaterThanEqExpression,
		GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression, MulExpression,
		NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{ElseIfExpression, IfExpression, PrefixExpression, TupleExpression},
	constant::CastExpression,
};
use reifydb_value::error::ValueError;

use crate::vm::volcano::udf_inline::{Inliner, Path, lookup};

impl<'c, 'r, 'tx> Inliner<'c, 'r, 'tx> {
	pub(crate) fn substitute(
		&mut self,
		path: &Path,
		expression: &Expression,
	) -> Result<Option<Expression>, ValueError> {
		Ok(Some(match expression {
			Expression::Variable(variable) => match lookup(path, variable.name()) {
				Some(bound) => bound,
				None => return Ok(None),
			},
			Expression::Constant(constant) => Expression::Constant(constant.clone()),
			Expression::Alias(alias) => return self.substitute(path, &alias.expression),
			Expression::Add(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Add(AddExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Sub(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Sub(SubExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Mul(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Mul(MulExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Div(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Div(DivExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Rem(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Rem(RemExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Equal(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Equal(EqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::NotEqual(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::NotEqual(NotEqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::LessThan(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::LessThan(LessThanExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::LessThanEqual(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::LessThanEqual(LessThanEqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::GreaterThan(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::GreaterThan(GreaterThanExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::GreaterThanEqual(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::GreaterThanEqual(GreaterThanEqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::And(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::And(AndExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Or(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Or(OrExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Xor(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Xor(XorExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Prefix(e) => {
				let Some(inner) = self.substitute(path, &e.expression)? else {
					return Ok(None);
				};
				Expression::Prefix(PrefixExpression {
					operator: e.operator.clone(),
					expression: Box::new(inner),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Cast(e) => {
				let Some(inner) = self.substitute(path, &e.expression)? else {
					return Ok(None);
				};
				Expression::Cast(CastExpression {
					expression: Box::new(inner),
					to: e.to.clone(),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Between(e) => {
				let (Some(value), Some((lower, upper))) =
					(self.substitute(path, &e.value)?, self.pair(path, &e.lower, &e.upper)?)
				else {
					return Ok(None);
				};
				Expression::Between(BetweenExpression {
					value: Box::new(value),
					lower,
					upper,
					fragment: e.fragment.clone(),
				})
			}
			Expression::In(e) => {
				let Some((value, list)) = self.pair(path, &e.value, &e.list)? else {
					return Ok(None);
				};
				Expression::In(InExpression {
					value,
					list,
					negated: e.negated,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Tuple(e) => {
				let Some(expressions) = self.all(path, &e.expressions)? else {
					return Ok(None);
				};
				Expression::Tuple(TupleExpression {
					expressions,
					fragment: e.fragment.clone(),
				})
			}
			Expression::If(e) => {
				let Some((condition, then_expr)) = self.pair(path, &e.condition, &e.then_expr)? else {
					return Ok(None);
				};
				let mut else_ifs = Vec::with_capacity(e.else_ifs.len());
				for else_if in &e.else_ifs {
					let Some((condition, then_expr)) =
						self.pair(path, &else_if.condition, &else_if.then_expr)?
					else {
						return Ok(None);
					};
					else_ifs.push(ElseIfExpression {
						condition,
						then_expr,
						fragment: else_if.fragment.clone(),
					});
				}
				let else_expr = match &e.else_expr {
					Some(otherwise) => match self.substitute(path, otherwise)? {
						Some(otherwise) => Some(Box::new(otherwise)),
						None => return Ok(None),
					},
					None => None,
				};
				Expression::If(IfExpression {
					condition,
					then_expr,
					else_ifs,
					else_expr,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Call(call) => {
				let Some(arguments) = self.all(path, &call.args)? else {
					return Ok(None);
				};
				return self.call(path, &call.func.0, arguments);
			}
			_ => return Ok(None),
		}))
	}

	fn pair(
		&mut self,
		path: &Path,
		left: &Expression,
		right: &Expression,
	) -> Result<Option<(Box<Expression>, Box<Expression>)>, ValueError> {
		match (self.substitute(path, left)?, self.substitute(path, right)?) {
			(Some(left), Some(right)) => Ok(Some((Box::new(left), Box::new(right)))),
			_ => Ok(None),
		}
	}

	fn all(&mut self, path: &Path, expressions: &[Expression]) -> Result<Option<Vec<Expression>>, ValueError> {
		let mut substituted = Vec::with_capacity(expressions.len());
		for expression in expressions {
			match self.substitute(path, expression)? {
				Some(expression) => substituted.push(expression),
				None => return Ok(None),
			}
		}
		Ok(Some(substituted))
	}
}
