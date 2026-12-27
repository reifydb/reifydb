// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::parse::{Parser, get_precedence_for_operator},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn advance(&mut self) -> Result<Token<TokenKind>, ValueError> {
		if self.token_index >= self.tokens.as_slice().len() {
			return Err(AstError::UnexpectedEof.into());
		}
		let token = self.tokens.as_slice()[self.token_index];
		self.token_index += 1;
		Ok(token)
	}

	pub(crate) fn consume(&mut self, expected: TokenKind) -> Result<Token<TokenKind>, ValueError> {
		self.current_expect(expected)?;
		self.advance()
	}

	pub(crate) fn consume_if(&mut self, expected: TokenKind) -> Result<Option<Token<TokenKind>>, ValueError> {
		if self.is_eof() || self.current()?.kind != expected {
			return Ok(None);
		}

		Ok(Some(self.consume(expected)?))
	}

	pub(crate) fn consume_while(&mut self, expected: TokenKind) -> Result<(), ValueError> {
		loop {
			if self.is_eof() || self.current()?.kind != expected {
				return Ok(());
			}
			self.advance()?;
		}
	}

	pub(crate) fn consume_literal(&mut self, expected: Literal) -> Result<Token<TokenKind>, ValueError> {
		self.current_expect_literal(expected)?;
		self.advance()
	}

	pub(crate) fn consume_operator(&mut self, expected: Operator) -> Result<Token<TokenKind>, ValueError> {
		self.current_expect_operator(expected)?;
		self.advance()
	}

	pub(crate) fn consume_keyword(&mut self, expected: Keyword) -> Result<Token<TokenKind>, ValueError> {
		self.current_expect_keyword(expected)?;
		self.advance()
	}

	pub(crate) fn consume_identifier(&mut self) -> Result<Token<TokenKind>, ValueError> {
		let token = self.advance()?;
		if matches!(token.kind, TokenKind::Identifier | TokenKind::Keyword(_)) {
			Ok(Token {
				kind: TokenKind::Identifier,
				..token
			})
		} else {
			Err(AstError::ExpectedIdentifier {
				fragment: self.tokens.fragment(&token),
			}
			.into())
		}
	}

	pub(crate) fn current(&self) -> Result<Token<TokenKind>, ValueError> {
		if self.token_index >= self.tokens.as_slice().len() {
			return Err(AstError::UnexpectedEof.into());
		}
		Ok(self.tokens.as_slice()[self.token_index])
	}

	pub(crate) fn is_next_keyword(&self, keyword: Keyword) -> bool {
		if self.token_index + 1 >= self.tokens.as_slice().len() {
			return false;
		}
		matches!(self.tokens.as_slice()[self.token_index + 1].kind, TokenKind::Keyword(k) if k == keyword)
	}

	pub(crate) fn current_expect(&self, expected: TokenKind) -> Result<(), ValueError> {
		let got = self.current()?;
		if got.kind == expected {
			Ok(())
		} else if let TokenKind::Identifier = expected {
			Err(AstError::ExpectedIdentifier {
				fragment: self.tokens.fragment(&got),
			}
			.into())
		} else {
			Err(AstError::UnexpectedToken {
				expected: format!("{:?}", expected),
				fragment: self.tokens.fragment(&got),
			}
			.into())
		}
	}

	pub(crate) fn current_expect_literal(&self, literal: Literal) -> Result<(), ValueError> {
		self.current_expect(TokenKind::Literal(literal))
	}

	pub(crate) fn current_expect_operator(&self, operator: Operator) -> Result<(), ValueError> {
		self.current_expect(TokenKind::Operator(operator))
	}

	pub(crate) fn current_expect_keyword(&self, keyword: Keyword) -> Result<(), ValueError> {
		self.current_expect(TokenKind::Keyword(keyword))
	}

	pub(crate) fn current_precedence(&self) -> Result<Precedence, ValueError> {
		if self.is_eof() {
			return Ok(Precedence::None);
		};

		let current = self.current()?;
		match current.kind {
			TokenKind::Operator(operator) => {
				if operator == Operator::Not && self.is_next_keyword(Keyword::In) {
					return Ok(Precedence::Comparison);
				}
				Ok(get_precedence_for_operator(operator))
			}
			TokenKind::Keyword(Keyword::Between) => Ok(Precedence::Comparison),
			TokenKind::Keyword(Keyword::In) => Ok(Precedence::Comparison),
			TokenKind::Keyword(Keyword::Contains) => Ok(Precedence::Comparison),
			_ => Ok(Precedence::None),
		}
	}

	pub(crate) fn is_eof(&self) -> bool {
		self.token_index >= self.tokens.as_slice().len()
	}

	pub(crate) fn current_is_operator(&self, operator: Operator) -> bool {
		matches!(self.current(), Ok(token) if token.is_operator(operator))
	}

	pub(crate) fn has_pipe_ahead(&self) -> bool {
		let pipes = self.pipes_ahead.get_or_init(|| pipes_ahead(self.tokens.as_slice()));
		pipes.get(self.token_index).copied().unwrap_or(false)
	}

	pub(crate) fn skip_new_line(&mut self) -> Result<(), ValueError> {
		self.consume_while(TokenKind::Separator(Separator::NewLine))?;
		Ok(())
	}
}

fn pipes_ahead(tokens: &[Token<TokenKind>]) -> Vec<bool> {
	let mut ahead = vec![false; tokens.len()];
	let mut outer = Vec::new();
	let mut found = false;
	for (index, token) in tokens.iter().enumerate().rev() {
		match token.kind {
			TokenKind::Operator(Operator::Pipe) => found = true,
			TokenKind::Separator(Separator::Semicolon) => found = false,
			TokenKind::Operator(Operator::OpenCurly | Operator::OpenBracket | Operator::OpenParen) => {
				found = outer.pop().unwrap_or(false);
			}
			TokenKind::Operator(Operator::CloseCurly | Operator::CloseBracket | Operator::CloseParen) => {
				outer.push(found);
				found = false;
			}
			_ => {}
		}
		ahead[index] = found;
	}
	ahead
}
