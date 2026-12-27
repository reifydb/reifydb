// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::Chars;

use reifydb_rql_syntax::token::token::{Span, Token, Tokens};
use reifydb_value::fragment::Fragment;
use thiserror::Error;

use crate::{ast::ast::*, token::token::TokenKind};

const DEPTH_MAX: u16 = 128;

#[derive(Error, Debug)]
pub enum ParserError {
	#[error("Unexpected token {0:?}, expected {1:?} at line {2}, column {3}")]
	UnexpectedToken(TokenKind, TokenKind, u32, u32),
	#[error("Unexpected EOF, expected {0:?} at line {1}, column {2}")]
	UnexpectedEOF(TokenKind, u32, u32),
	#[error("Invalid escape in string at line {0}, column {1}")]
	InvalidEscape(u32, u32),
	#[error("Nesting deeper than {max} levels at line {0}, column {1}", max = DEPTH_MAX)]
	TooDeep(u32, u32),
}

pub struct Parser {
	tokens: Tokens<TokenKind>,
	pos: usize,
	depth: u16,
}

impl Parser {
	pub fn new(tokens: Tokens<TokenKind>) -> Self {
		Self {
			tokens,
			pos: 0,
			depth: 0,
		}
	}

	pub fn parse_operation(&mut self) -> Result<AstOperation, ParserError> {
		let token = self.peek();
		let mut op_token = token;
		let mut name = None;

		if token.kind == TokenKind::Name && self.tokens.text(&token) == "query" {
			op_token = self.consume();
			if self.peek().kind == TokenKind::Name {
				let t = self.consume();
				name = Some(self.tokens.fragment(&t));
			}
		}

		let selections = self.parse_selection_set()?;

		Ok(AstOperation {
			token: self.tokens.fragment(&op_token),
			name,
			selections,
		})
	}

	fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T, ParserError>) -> Result<T, ParserError> {
		if self.depth == DEPTH_MAX {
			let span = self.peek().span;
			return Err(ParserError::TooDeep(span.line, span.column));
		}
		self.depth += 1;
		let parsed = parse(self);
		self.depth -= 1;
		parsed
	}

	fn parse_selection_set(&mut self) -> Result<Vec<AstSelection>, ParserError> {
		self.nested(|parser| {
			parser.expect(TokenKind::BraceOpen)?;
			let mut selections = Vec::new();

			while parser.peek().kind != TokenKind::BraceClose && !parser.is_eof() {
				selections.push(parser.parse_selection()?);
			}

			parser.expect(TokenKind::BraceClose)?;
			Ok(selections)
		})
	}

	fn parse_selection(&mut self) -> Result<AstSelection, ParserError> {
		let field = self.parse_field()?;
		Ok(AstSelection::Field(Box::new(field)))
	}

	fn parse_field(&mut self) -> Result<AstField, ParserError> {
		let token = self.expect(TokenKind::Name)?;
		let mut name = self.tokens.fragment(&token);
		let mut alias = None;

		if self.peek().kind == TokenKind::Colon {
			self.consume();
			alias = Some(name);
			let t = self.expect(TokenKind::Name)?;
			name = self.tokens.fragment(&t);
		}

		let arguments = if self.peek().kind == TokenKind::ParenOpen {
			Some(self.parse_arguments()?)
		} else {
			None
		};

		let selections = if self.peek().kind == TokenKind::BraceOpen {
			Some(self.parse_selection_set()?)
		} else {
			None
		};

		Ok(AstField {
			token: self.tokens.fragment(&token),
			alias,
			name,
			arguments,
			selections,
		})
	}

	fn parse_arguments(&mut self) -> Result<Vec<AstArgument>, ParserError> {
		self.expect(TokenKind::ParenOpen)?;
		let mut arguments = Vec::new();

		while self.peek().kind != TokenKind::ParenClose && !self.is_eof() {
			let token = self.expect(TokenKind::Name)?;
			let name = self.tokens.fragment(&token);
			self.expect(TokenKind::Colon)?;
			let value = self.parse_value()?;
			arguments.push(AstArgument {
				token: self.tokens.fragment(&token),
				name,
				value,
			});
		}

		self.expect(TokenKind::ParenClose)?;
		Ok(arguments)
	}

	fn parse_value(&mut self) -> Result<AstValue, ParserError> {
		let token = self.peek();
		match token.kind {
			TokenKind::Dollar => {
				self.consume();
				let var = self.expect(TokenKind::Name)?;
				Ok(AstValue::Variable(self.tokens.fragment(&var)))
			}
			TokenKind::IntLiteral => Ok(AstValue::Int(self.consume_fragment())),
			TokenKind::FloatLiteral => Ok(AstValue::Float(self.consume_fragment())),
			TokenKind::StringLiteral => Ok(AstValue::String(decode_string(&self.consume_fragment())?)),
			TokenKind::BooleanLiteral => Ok(AstValue::Bool(self.consume_fragment())),
			TokenKind::Name => {
				let t = self.consume_fragment();
				if t.text() == "null" {
					Ok(AstValue::Null(t))
				} else if t.text() == "true" || t.text() == "false" {
					Ok(AstValue::Bool(t))
				} else {
					Ok(AstValue::Enum(t))
				}
			}
			TokenKind::BracketOpen => self.nested(|parser| {
				parser.consume();
				let mut values = Vec::new();
				while parser.peek().kind != TokenKind::BracketClose && !parser.is_eof() {
					values.push(parser.parse_value()?);
				}
				parser.expect(TokenKind::BracketClose)?;
				Ok(AstValue::List(values))
			}),
			TokenKind::BraceOpen => self.nested(|parser| {
				parser.consume();
				let mut fields = Vec::new();
				while parser.peek().kind != TokenKind::BraceClose && !parser.is_eof() {
					let t = parser.expect(TokenKind::Name)?;
					let name = parser.tokens.fragment(&t);
					parser.expect(TokenKind::Colon)?;
					let value = parser.parse_value()?;
					fields.push(AstObjectField {
						token: parser.tokens.fragment(&t),
						name,
						value,
					});
				}
				parser.expect(TokenKind::BraceClose)?;
				Ok(AstValue::Object(fields))
			}),
			_ => Err(ParserError::UnexpectedToken(
				token.kind,
				TokenKind::Name,
				token.span.line,
				token.span.column,
			)),
		}
	}

	fn expect(&mut self, kind: TokenKind) -> Result<Token<TokenKind>, ParserError> {
		let token = self.peek();
		if token.kind == kind {
			Ok(self.consume())
		} else if self.is_eof() {
			Err(ParserError::UnexpectedEOF(kind, token.span.line, token.span.column))
		} else {
			Err(ParserError::UnexpectedToken(token.kind, kind, token.span.line, token.span.column))
		}
	}

	fn consume(&mut self) -> Token<TokenKind> {
		let token = self.tokens.as_slice()[self.pos];
		self.pos += 1;
		token
	}

	fn consume_fragment(&mut self) -> Fragment {
		let token = self.consume();
		self.tokens.fragment(&token)
	}

	fn peek(&self) -> Token<TokenKind> {
		let tokens = self.tokens.as_slice();
		if self.pos < tokens.len() {
			tokens[self.pos]
		} else {
			let span = tokens.last().map(|t| t.span).unwrap_or(Span {
				start: 0,
				end: 0,
				outer_start: 0,
				outer_end: 0,
				line: 1,
				column: 0,
			});
			Token {
				kind: TokenKind::EOF,
				span,
			}
		}
	}

	fn is_eof(&self) -> bool {
		self.pos >= self.tokens.as_slice().len()
	}
}

fn decode_string(token: &Fragment) -> Result<Fragment, ParserError> {
	let invalid = || ParserError::InvalidEscape(token.line().0, token.column().0);
	let unit = |chars: &mut Chars<'_>| -> Option<u32> {
		(0..4).try_fold(0, |unit, _| Some(unit * 16 + chars.next()?.to_digit(16)?))
	};

	let raw = token.text();
	let mut chars = raw[1..raw.len() - 1].chars();
	let mut text = String::with_capacity(raw.len());
	while let Some(ch) = chars.next() {
		if ch != '\\' {
			text.push(ch);
			continue;
		}
		let decoded = match chars.next().ok_or_else(invalid)? {
			ch @ ('"' | '\\' | '/') => ch,
			'b' => '\u{8}',
			'f' => '\u{c}',
			'n' => '\n',
			'r' => '\r',
			't' => '\t',
			'u' => {
				let high = unit(&mut chars).ok_or_else(invalid)?;
				let code = if (0xD800..0xDC00).contains(&high) {
					if chars.next() != Some('\\') || chars.next() != Some('u') {
						return Err(invalid());
					}
					let low = unit(&mut chars)
						.filter(|low| (0xDC00..0xE000).contains(low))
						.ok_or_else(invalid)?;
					0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00)
				} else {
					high
				};
				char::from_u32(code).ok_or_else(invalid)?
			}
			_ => return Err(invalid()),
		};
		text.push(decoded);
	}
	Ok(token.with_text(text))
}
