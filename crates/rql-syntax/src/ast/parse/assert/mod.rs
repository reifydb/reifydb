// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstAssert, parse::Parser},
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_assert(&mut self) -> Result<AstAssert, ValueError> {
		let start = self.current()?;
		let token = self.consume_keyword(Keyword::Assert)?;

		let expect_error = if !self.is_eof() && self.current()?.kind == TokenKind::Keyword(Keyword::Error) {
			self.advance()?;
			true
		} else {
			false
		};

		self.consume_operator(Operator::OpenCurly)?;

		let is_multi = expect_error || self.is_multi_statement_block();

		let (node, rql) = if is_multi {
			let body_start_pos = self.token_index;

			loop {
				self.skip_new_line()?;

				if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
					break;
				}

				let _node = self.parse_node(Precedence::None)?;

				if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					continue;
				}

				self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
			}

			let body_end_pos = self.token_index;
			let rql = if body_start_pos < body_end_pos {
				let start = self.tokens.as_slice()[body_start_pos].span.outer_start as usize;
				let end = self.tokens.as_slice()[body_end_pos - 1].span.outer_end as usize;
				self.tokens.source()[start..end].trim().to_string()
			} else {
				String::new()
			};

			(None, Some(rql))
		} else {
			let node = Box::new(self.parse_node(Precedence::None)?);
			(Some(node), None)
		};

		self.consume_operator(Operator::CloseCurly)?;

		let message = if !self.is_eof() && self.current()?.kind == TokenKind::Literal(Literal::Text) {
			Some(self.advance()?)
		} else {
			None
		};

		Ok(AstAssert {
			token: self.tokens.fragment(&token),
			node,
			body: rql,
			expect_error,
			message: message.map(|t| self.tokens.fragment(&t)),
			rql: self.source_since(&start),
		})
	}

	fn is_multi_statement_block(&self) -> bool {
		let mut depth = 1u32;
		let mut pos = self.token_index;
		while pos < self.tokens.as_slice().len() {
			match self.tokens.as_slice()[pos].kind {
				TokenKind::Operator(Operator::OpenCurly) => depth += 1,
				TokenKind::Operator(Operator::CloseCurly) => {
					depth -= 1;
					if depth == 0 {
						return false;
					}
				}
				TokenKind::Separator(Separator::Semicolon) if depth == 1 => return true,
				_ => {}
			}
			pos += 1;
		}
		false
	}
}

#[cfg(test)]
pub mod tests;
