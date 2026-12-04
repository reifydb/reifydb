// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::expression::AstTuple,
		parse::{Parser, Precedence},
	},
	token::{
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_tuple(&mut self) -> Result<AstTuple<'bump>, ValueError> {
		let token = self.consume_operator(Operator::OpenParen)?;
		self.parse_tuple_call(token)
	}

	pub(crate) fn parse_tuple_call(&mut self, operator: Token<'bump>) -> Result<AstTuple<'bump>, ValueError> {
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
			token: operator,
			nodes,
		})
	}
}

#[cfg(test)]
pub mod tests;
