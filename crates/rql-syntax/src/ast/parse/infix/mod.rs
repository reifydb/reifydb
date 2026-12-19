// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstInfix, InfixOperator},
		},
		parse::Parser,
	},
	diagnostic::AstError,
	token::{
		operator::Operator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_infix(&mut self, start: Token<TokenKind>, left: Ast) -> Result<AstInfix, ValueError> {
		let precedence = self.current_precedence()?;
		let operator_token = self.current()?;
		let operator = self.parse_infix_operator()?;

		let right = match &operator {
			InfixOperator::Call(_) => Ast::Tuple(self.parse_tuple_call(operator_token)?),
			_ => self.parse_node(precedence)?,
		};

		let token = left.token().clone();
		let full_fragment = match operator {
			InfixOperator::Call(_) | InfixOperator::AccessNamespace(_) => self.source_since(&start),
			_ => Fragment::None,
		};
		Ok(AstInfix {
			token,
			left: Box::new(left),
			operator,
			right: Box::new(right),
			full_fragment,
		})
	}

	pub(crate) fn parse_infix_operator(&mut self) -> Result<InfixOperator, ValueError> {
		let token = self.advance()?;
		match token.kind {
			TokenKind::Operator(operator) => match operator {
				Operator::OpenParen => Ok(InfixOperator::Call(self.tokens.fragment(&token))),
				Operator::Plus => Ok(InfixOperator::Add(self.tokens.fragment(&token))),
				Operator::Minus => Ok(InfixOperator::Subtract(self.tokens.fragment(&token))),
				Operator::Asterisk => Ok(InfixOperator::Multiply(self.tokens.fragment(&token))),
				Operator::Slash => Ok(InfixOperator::Divide(self.tokens.fragment(&token))),
				Operator::Percent => Ok(InfixOperator::Rem(self.tokens.fragment(&token))),
				Operator::Equal => Ok(InfixOperator::Assign(self.tokens.fragment(&token))),
				Operator::DoubleEqual => Ok(InfixOperator::Equal(self.tokens.fragment(&token))),
				Operator::BangEqual => Ok(InfixOperator::NotEqual(self.tokens.fragment(&token))),
				Operator::LeftAngle => Ok(InfixOperator::LessThan(self.tokens.fragment(&token))),
				Operator::LeftAngleEqual => {
					Ok(InfixOperator::LessThanEqual(self.tokens.fragment(&token)))
				}
				Operator::RightAngle => Ok(InfixOperator::GreaterThan(self.tokens.fragment(&token))),
				Operator::RightAngleEqual => {
					Ok(InfixOperator::GreaterThanEqual(self.tokens.fragment(&token)))
				}
				Operator::Colon => Ok(InfixOperator::TypeAscription(self.tokens.fragment(&token))),

				Operator::Dot => Ok(InfixOperator::AccessTable(self.tokens.fragment(&token))),
				Operator::DoubleColon => {
					Ok(InfixOperator::AccessNamespace(self.tokens.fragment(&token)))
				}
				Operator::And => Ok(InfixOperator::And(self.tokens.fragment(&token))),
				Operator::Or => Ok(InfixOperator::Or(self.tokens.fragment(&token))),
				Operator::Xor => Ok(InfixOperator::Xor(self.tokens.fragment(&token))),
				_ => Err(AstError::UnsupportedToken {
					fragment: self.tokens.fragment(&token),
				}
				.into()),
			},
			_ => Err(AstError::UnsupportedToken {
				fragment: self.tokens.fragment(&token),
			}
			.into()),
		}
	}
}

#[cfg(test)]
pub mod tests;
