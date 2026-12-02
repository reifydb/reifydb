// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstInfix, InfixOperator},
		},
		parse::Parser,
	},
	bump::{BumpBox, BumpFragment},
	diagnostic::AstError,
	token::{operator::Operator, token::TokenKind},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_infix(&mut self, left: Ast<'bump>) -> Result<AstInfix<'bump>, ValueError> {
		let precedence = self.current_precedence()?;
		let operator = self.parse_infix_operator()?;

		let right = match &operator {
			InfixOperator::Call(token) => Ast::Tuple(self.parse_tuple_call(*token)?),
			_ => self.parse_node(precedence)?,
		};

		let token = *left.token();
		let full_fragment = match operator {
			InfixOperator::Call(_) | InfixOperator::AccessNamespace(_) => self.span_since(&token.fragment),
			_ => BumpFragment::None,
		};
		Ok(AstInfix {
			token,
			left: BumpBox::new_in(left, self.bump()),
			operator,
			right: BumpBox::new_in(right, self.bump()),
			full_fragment,
		})
	}

	pub(crate) fn parse_infix_operator(&mut self) -> Result<InfixOperator<'bump>, ValueError> {
		let token = self.advance()?;
		match token.kind {
			TokenKind::Operator(operator) => match operator {
				Operator::OpenParen => Ok(InfixOperator::Call(token)),
				Operator::Plus => Ok(InfixOperator::Add(token)),
				Operator::Minus => Ok(InfixOperator::Subtract(token)),
				Operator::Asterisk => Ok(InfixOperator::Multiply(token)),
				Operator::Slash => Ok(InfixOperator::Divide(token)),
				Operator::Percent => Ok(InfixOperator::Rem(token)),
				Operator::Equal => Ok(InfixOperator::Assign(token)),
				Operator::DoubleEqual => Ok(InfixOperator::Equal(token)),
				Operator::BangEqual => Ok(InfixOperator::NotEqual(token)),
				Operator::LeftAngle => Ok(InfixOperator::LessThan(token)),
				Operator::LeftAngleEqual => Ok(InfixOperator::LessThanEqual(token)),
				Operator::RightAngle => Ok(InfixOperator::GreaterThan(token)),
				Operator::RightAngleEqual => Ok(InfixOperator::GreaterThanEqual(token)),
				Operator::Colon => Ok(InfixOperator::TypeAscription(token)),

				Operator::Dot => Ok(InfixOperator::AccessTable(token)),
				Operator::DoubleColon => Ok(InfixOperator::AccessNamespace(token)),
				Operator::And => Ok(InfixOperator::And(token)),
				Operator::Or => Ok(InfixOperator::Or(token)),
				Operator::Xor => Ok(InfixOperator::Xor(token)),
				_ => Err(AstError::UnsupportedToken {
					fragment: token.fragment.to_owned(),
				}
				.into()),
			},
			_ => Err(AstError::UnsupportedToken {
				fragment: token.fragment.to_owned(),
			}
			.into()),
		}
	}
}

#[cfg(test)]
pub mod tests;
