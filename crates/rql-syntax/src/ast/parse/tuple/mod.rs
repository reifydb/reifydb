// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::expression::AstTuple, parse::Parser},
	print::precedence::Precedence,
	token::{
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_tuple(&mut self) -> Result<AstTuple, ValueError> {
		let token = self.consume_operator(Operator::OpenParen)?;
		self.parse_tuple_call(token)
	}

	pub(crate) fn parse_tuple_call(&mut self, operator: Token<TokenKind>) -> Result<AstTuple, ValueError> {
		let mut nodes = Vec::with_capacity(4);
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseParen) {
				break;
			}
			nodes.push(self.parse_node(Precedence::None)?);
			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
				break;
			};
		}

		self.consume_operator(Operator::CloseParen)?;
		Ok(AstTuple {
			token: self.tokens.fragment(&operator),
			nodes,
		})
	}
}

#[cfg(test)]
pub mod tests;
