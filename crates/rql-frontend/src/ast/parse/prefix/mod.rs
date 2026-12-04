// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstLiteralNumber, AstPrefix, AstPrefixOperator},
			query::AstLiteral,
		},
		parse::{Parser, Precedence},
	},
	bump::{BumpBox, BumpFragment},
	diagnostic::AstError,
	token::{
		operator::Operator,
		token::{Literal, Token, TokenKind},
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_prefix(&mut self) -> Result<Ast<'bump>, ValueError> {
		let operator = self.parse_prefix_operator()?;

		let precedence = match &operator {
			AstPrefixOperator::Not(_) => Precedence::Assignment,
			_ => Precedence::Prefix,
		};

		let expr = self.parse_node(precedence)?;

		if matches!(operator, AstPrefixOperator::Negate(_))
			&& let Ast::Literal(AstLiteral::Number(literal)) = &expr
		{
			let text = self.bump().alloc_str(&format!("-{}", literal.0.fragment.text()));
			return Ok(Ast::Literal(AstLiteral::Number(AstLiteralNumber(Token {
				kind: TokenKind::Literal(Literal::Number),
				fragment: BumpFragment::Statement {
					column: operator.token().fragment.column(),
					line: operator.token().fragment.line(),
					offset: 0,
					source_end: 0,
					text,
				},
			}))));
		}

		Ok(Ast::Prefix(AstPrefix {
			operator,
			node: BumpBox::new_in(expr, self.bump()),
		}))
	}

	fn parse_prefix_operator(&mut self) -> Result<AstPrefixOperator<'bump>, ValueError> {
		let token = self.advance()?;
		match token.kind {
			TokenKind::Operator(operator) => match operator {
				Operator::Plus => Ok(AstPrefixOperator::Plus(token)),
				Operator::Minus => Ok(AstPrefixOperator::Negate(token)),
				Operator::Bang => Ok(AstPrefixOperator::Not(token)),
				Operator::Not => Ok(AstPrefixOperator::Not(token)),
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
