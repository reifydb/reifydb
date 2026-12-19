// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::AstCast, parse::Parser},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_cast(&mut self) -> Result<AstCast, ValueError> {
		let token = self.consume_keyword(Keyword::Cast)?;
		let paren = self.consume_operator(Operator::OpenParen)?;
		self.skip_new_line()?;
		let expression = Box::new(self.parse_node(Precedence::None)?);
		if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
			return Err(AstError::UnexpectedToken {
				expected: "cast(value, type)".to_string(),
				fragment: self.current().map(|t| self.tokens.fragment(&t))?,
			}
			.into());
		}
		self.skip_new_line()?;
		let ty = self.parse_type()?;
		self.skip_new_line()?;
		self.consume_operator(Operator::CloseParen)?;
		Ok(AstCast {
			token: self.tokens.fragment(&token),
			paren: self.tokens.fragment(&paren),
			expression,
			ty,
		})
	}
}

#[cfg(test)]
pub mod tests;
