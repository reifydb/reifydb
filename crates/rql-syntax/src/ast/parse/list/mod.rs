// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstList, parse::Parser},
	print::precedence::Precedence,
	token::{operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_list(&mut self) -> Result<AstList, ValueError> {
		let token = self.consume_operator(Operator::OpenBracket)?;

		let mut nodes = Vec::with_capacity(4);
		loop {
			self.skip_new_line()?;

			let should_break = if let Ok(current) = self.current() {
				current.is_operator(Operator::CloseBracket)
			} else {
				true
			};

			if should_break {
				break;
			}

			self.consume_if(TokenKind::Separator(Separator::Comma))?;

			nodes.push(self.parse_node(Precedence::None)?);
		}

		self.consume_operator(Operator::CloseBracket)?;
		Ok(AstList {
			token: self.tokens.fragment(&token),
			nodes,
		})
	}
}

#[cfg(test)]
pub mod tests;
