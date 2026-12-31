// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{document::position::Pos, parse::error::ParseError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenKind {
	Exclamation,
	Dollar,
	Ampersand,
	ParenOpen,
	ParenClose,
	Spread,
	Colon,
	Equals,
	At,
	BracketOpen,
	BracketClose,
	BraceOpen,
	Pipe,
	BraceClose,
	Name,
	Number,
	String,
	BlockString,
	End,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Token<'a> {
	pub(crate) kind: TokenKind,
	pub(crate) text: &'a str,
	pub(crate) pos: Pos,
}

pub(crate) struct Tokens<'a> {
	rest: &'a str,
	pos: Pos,
}

impl TokenKind {
	pub(crate) fn describe(self) -> &'static str {
		match self {
			TokenKind::Exclamation => "`!`",
			TokenKind::Dollar => "`$`",
			TokenKind::Ampersand => "`&`",
			TokenKind::ParenOpen => "`(`",
			TokenKind::ParenClose => "`)`",
			TokenKind::Spread => "`...`",
			TokenKind::Colon => "`:`",
			TokenKind::Equals => "`=`",
			TokenKind::At => "`@`",
			TokenKind::BracketOpen => "`[`",
			TokenKind::BracketClose => "`]`",
			TokenKind::BraceOpen => "`{`",
			TokenKind::Pipe => "`|`",
			TokenKind::BraceClose => "`}`",
			TokenKind::Name => "a name",
			TokenKind::Number => "a number",
			TokenKind::String | TokenKind::BlockString => "a string",
			TokenKind::End => "the end of the text",
		}
	}
}

impl<'a> Tokens<'a> {
	pub(crate) fn new(text: &'a str) -> Self {
		Self {
			rest: text,
			pos: Pos {
				line: 1,
				column: 1,
			},
		}
	}

	pub(crate) fn next(&mut self) -> Result<Token<'a>, ParseError> {
		self.skip_ignored();
		let Some(first) = self.rest.chars().next() else {
			return Ok(self.token(TokenKind::End, 0));
		};
		let kind = match first {
			'!' => TokenKind::Exclamation,
			'$' => TokenKind::Dollar,
			'&' => TokenKind::Ampersand,
			'(' => TokenKind::ParenOpen,
			')' => TokenKind::ParenClose,
			':' => TokenKind::Colon,
			'=' => TokenKind::Equals,
			'@' => TokenKind::At,
			'[' => TokenKind::BracketOpen,
			']' => TokenKind::BracketClose,
			'{' => TokenKind::BraceOpen,
			'|' => TokenKind::Pipe,
			'}' => TokenKind::BraceClose,
			'.' if self.rest.starts_with("...") => return Ok(self.token(TokenKind::Spread, 3)),
			'"' if self.rest.starts_with("\"\"\"") => return self.block_string(),
			'"' => return self.string(),
			'-' | '0'..='9' => return self.number(),
			'a'..='z' | 'A'..='Z' | '_' => {
				let length = self.rest.bytes().take_while(|byte| is_name_byte(*byte)).count();
				return Ok(self.token(TokenKind::Name, length));
			}
			other => return Err(ParseError::at(format!("unexpected character {other:?}"), self.pos)),
		};
		Ok(self.token(kind, 1))
	}

	fn token(&mut self, kind: TokenKind, length: usize) -> Token<'a> {
		let pos = self.pos;
		Token {
			kind,
			text: self.take(length),
			pos,
		}
	}

	fn take(&mut self, length: usize) -> &'a str {
		let (taken, rest) = self.rest.split_at(length);
		let mut characters = taken.chars().peekable();
		while let Some(character) = characters.next() {
			step(&mut self.pos, character, characters.peek().copied());
		}
		self.rest = rest;
		taken
	}

	fn skip_ignored(&mut self) {
		loop {
			let blank = self.rest.len() - self.rest.trim_start_matches(is_ignored).len();
			self.take(blank);
			if !self.rest.starts_with('#') {
				return;
			}
			self.take(self.rest.find(['\r', '\n']).unwrap_or(self.rest.len()));
		}
	}

	fn number(&mut self) -> Result<Token<'a>, ParseError> {
		let bytes = self.rest.as_bytes();
		let digits = |from: usize| bytes[from..].iter().take_while(|byte| byte.is_ascii_digit()).count();
		let invalid = || ParseError::at("invalid number", self.pos);

		let start = usize::from(bytes[0] == b'-');
		let whole = digits(start);
		if whole == 0 || (whole > 1 && bytes[start] == b'0') {
			return Err(invalid());
		}
		let mut end = start + whole;
		if bytes.get(end) == Some(&b'.') {
			let fraction = digits(end + 1);
			if fraction == 0 {
				return Err(invalid());
			}
			end += 1 + fraction;
		}
		if matches!(bytes.get(end), Some(b'e' | b'E')) {
			end += 1 + usize::from(matches!(bytes.get(end + 1), Some(b'+' | b'-')));
			let exponent = digits(end);
			if exponent == 0 {
				return Err(invalid());
			}
			end += exponent;
		}
		if bytes.get(end).is_some_and(|byte| *byte == b'.' || is_name_byte(*byte)) {
			return Err(invalid());
		}
		Ok(self.token(TokenKind::Number, end))
	}

	fn string(&mut self) -> Result<Token<'a>, ParseError> {
		let mut escaped = false;
		for (at, byte) in self.rest.bytes().enumerate().skip(1) {
			match byte {
				b'\r' | b'\n' => break,
				_ if escaped => escaped = false,
				b'\\' => escaped = true,
				b'"' => {
					let mut token = self.token(TokenKind::String, at + 1);
					token.text = &token.text[1..at];
					return Ok(token);
				}
				_ => {}
			}
		}
		Err(ParseError::at("the string is never closed", self.pos))
	}

	fn block_string(&mut self) -> Result<Token<'a>, ParseError> {
		let mut at = 3;
		while let Some(found) = self.rest[at..].find("\"\"\"") {
			let end = at + found;
			if self.rest.as_bytes()[end - 1] == b'\\' {
				at = end + 3;
				continue;
			}
			let mut token = self.token(TokenKind::BlockString, end + 3);
			token.text = &token.text[3..end];
			return Ok(token);
		}
		Err(ParseError::at("the block string is never closed", self.pos))
	}
}

pub(crate) fn step(pos: &mut Pos, character: char, next: Option<char>) {
	match character {
		'\r' if next == Some('\n') => {}
		'\r' | '\n' => {
			pos.line += 1;
			pos.column = 1;
		}
		_ => pos.column += 1,
	}
}

pub(crate) fn word_length(text: &str) -> usize {
	let Some(first) = text.chars().next() else {
		return 0;
	};
	let mut tokens = Tokens::new(text);
	if is_ignored(first) || first == '#' || tokens.next().is_err() {
		return first.len_utf8();
	}
	let name = match first {
		'@' | '$' => tokens.rest.bytes().take_while(|byte| is_name_byte(*byte)).count(),
		_ => 0,
	};
	let length = text.len() - tokens.rest.len() + name;
	text[..length].find(['\r', '\n']).unwrap_or(length)
}

fn is_name_byte(byte: u8) -> bool {
	byte.is_ascii_alphanumeric() || byte == b'_'
}

fn is_ignored(character: char) -> bool {
	matches!(character, ' ' | ',' | '\t' | '\r' | '\n' | '\u{feff}')
}
