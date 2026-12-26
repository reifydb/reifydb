// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstLiteralNumber, AstPrefix, AstPrefixOperator},
			query::AstLiteral,
		},
		parse::Parser,
	},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{operator::Operator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_prefix(&mut self) -> Result<Ast, ValueError> {
		let operator = self.parse_prefix_operator()?;

		let precedence = match &operator {
			AstPrefixOperator::Not(_) => Precedence::Assignment,
			_ => Precedence::Prefix,
		};

		let expr = self.parse_node(precedence)?;
		if matches!(expr, Ast::Nop) {
			return Err(AstError::UnexpectedEof.into());
		}

		if matches!(operator, AstPrefixOperator::Negate(_))
			&& let Ast::Literal(AstLiteral::Number(literal)) = &expr
		{
			return Ok(Ast::Literal(AstLiteral::Number(AstLiteralNumber {
				fragment: Fragment::derived(format!("-{}", literal.fragment.text()), operator.token()),
				lifted: literal.lifted,
			})));
		}

		Ok(Ast::Prefix(AstPrefix {
			operator,
			node: Box::new(expr),
		}))
	}

	fn parse_prefix_operator(&mut self) -> Result<AstPrefixOperator, ValueError> {
		let token = self.advance()?;
		match token.kind {
			TokenKind::Operator(operator) => match operator {
				Operator::Plus => Ok(AstPrefixOperator::Plus(self.tokens.fragment(&token))),
				Operator::Minus => Ok(AstPrefixOperator::Negate(self.tokens.fragment(&token))),
				Operator::Bang => Ok(AstPrefixOperator::Not(self.tokens.fragment(&token))),
				Operator::Not => Ok(AstPrefixOperator::Not(self.tokens.fragment(&token))),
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
