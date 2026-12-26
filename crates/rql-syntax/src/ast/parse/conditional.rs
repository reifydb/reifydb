// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{
	ast::{
		ast::control::{AstBlock, AstElseIf, AstIf},
		parse::Parser,
	},
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_if(&mut self) -> Result<AstIf, ValueError> {
		let token = self.current()?;

		if !self.current()?.is_keyword(Keyword::If) {
			let fragment = self.current().map(|t| self.tokens.fragment(&t))?;
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "expected 'if'".to_string(),
				},
				message: format!(
					"Unexpected token: expected {}, got {}",
					"expected 'if'",
					fragment.text()
				),
				fragment,
			}));
		}
		self.advance()?;

		let condition = Box::new(self.parse_condition(|parser| parser.parse_node(Precedence::None))?);

		let then_block = self.parse_block()?;

		let else_ifs = self.parse_else_if_chain()?;

		let else_block = self.parse_else_block()?;

		Ok(AstIf {
			token: self.tokens.fragment(&token),
			condition,
			then_block,
			else_ifs,
			else_block,
		})
	}

	pub(crate) fn parse_condition<T>(
		&mut self,
		parse: impl FnOnce(&mut Self) -> Result<T, ValueError>,
	) -> Result<T, ValueError> {
		let outer = self.condition_start.replace(self.token_index);
		let condition = parse(self);
		self.condition_start = outer;
		condition
	}

	pub(crate) fn is_bracketed_condition(&self) -> bool {
		let Some(start) = self.condition_start else {
			return false;
		};
		if self.tokens.as_slice()[self.token_index + 1].is_operator(Operator::CloseParen) {
			return false;
		}
		let mut open = 0;
		for token in &self.tokens.as_slice()[start..self.token_index] {
			match token.kind {
				TokenKind::Operator(
					Operator::OpenCurly | Operator::OpenBracket | Operator::OpenParen,
				) => open += 1,
				TokenKind::Operator(
					Operator::CloseCurly | Operator::CloseBracket | Operator::CloseParen,
				) => open -= 1,
				_ => {}
			}
		}
		open == 0
	}

	fn skip_new_line_before_else(&mut self) {
		let mut token_index = self.token_index;
		while token_index < self.tokens.as_slice().len()
			&& self.tokens.as_slice()[token_index].is_separator(Separator::NewLine)
		{
			token_index += 1;
		}

		if token_index < self.tokens.as_slice().len()
			&& self.tokens.as_slice()[token_index].is_keyword(Keyword::Else)
		{
			self.token_index = token_index;
		}
	}

	fn parse_else_if_chain(&mut self) -> Result<Vec<AstElseIf>, ValueError> {
		let mut else_ifs = Vec::new();

		while !self.is_eof() {
			self.skip_new_line_before_else();

			if self.is_eof() || !self.current()?.is_keyword(Keyword::Else) {
				break;
			}

			let next_pos = self.token_index + 1;
			if next_pos >= self.tokens.as_slice().len() {
				break;
			}

			let next_token = &self.tokens.as_slice()[next_pos];
			if !next_token.is_keyword(Keyword::If) {
				break;
			}

			let else_token = self.advance()?;
			self.advance()?;

			let condition = Box::new(self.parse_condition(|parser| parser.parse_node(Precedence::None))?);

			let then_block = self.parse_block()?;

			else_ifs.push(AstElseIf {
				token: self.tokens.fragment(&else_token),
				condition,
				then_block,
			});
		}

		Ok(else_ifs)
	}

	fn parse_else_block(&mut self) -> Result<Option<AstBlock>, ValueError> {
		self.skip_new_line_before_else();

		if self.is_eof() || !self.current()?.is_keyword(Keyword::Else) {
			return Ok(None);
		}

		self.advance()?;

		let block = self.parse_block()?;

		Ok(Some(block))
	}
}
