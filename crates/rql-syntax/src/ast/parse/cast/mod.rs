// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::AstCast,
		parse::{Parser, Precedence},
	},
	bump::BumpBox,
	diagnostic::AstError,
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_cast(&mut self) -> Result<AstCast<'bump>, ValueError> {
		let token = self.consume_keyword(Keyword::Cast)?;
		let paren = self.consume_operator(Operator::OpenParen)?;
		self.skip_new_line()?;
		let expression = BumpBox::new_in(self.parse_node(Precedence::None)?, self.bump());
		if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
			return Err(AstError::UnexpectedToken {
				expected: "cast(value, type)".to_string(),
				fragment: self.current()?.fragment.to_owned(),
			}
			.into());
		}
		self.skip_new_line()?;
		let ty = self.parse_type()?;
		self.skip_new_line()?;
		self.consume_operator(Operator::CloseParen)?;
		Ok(AstCast {
			token,
			paren,
			expression,
			ty,
		})
	}
}

#[cfg(test)]
pub mod tests;
