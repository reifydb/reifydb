// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{
	cursor::Cursor,
	token::{Token, TokenKind},
};

pub fn scan_identifier<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	if !cursor.peek().is_some_and(is_identifier_start) {
		return None;
	}

	cursor.consume_while(is_identifier_char);

	Some(Token {
		kind: TokenKind::Identifier,
		fragment: cursor.make_fragment(start_pos, start_line, start_column),
	})
}

pub fn scan_quoted_identifier<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	if cursor.peek()? != '`' {
		return None;
	}

	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();
	cursor.consume();

	let ident_start = cursor.pos();

	while let Some(ch) = cursor.peek() {
		if ch == '`' {
			let ident_end = cursor.pos();
			cursor.consume();

			let fragment = cursor.make_utf8_fragment(
				ident_start,
				ident_end,
				start_line,
				start_column + 1,
				start_pos,
			);

			return Some(Token {
				kind: TokenKind::Identifier,
				fragment,
			});
		}
		cursor.consume();
	}

	None
}

pub fn scan_digit_starting_identifier<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	let state = cursor.save_state();

	if !cursor.peek().is_some_and(|c| c.is_ascii_digit()) {
		return None;
	}

	let prefix = cursor.peek_str(2);
	if prefix.eq_ignore_ascii_case("0x") || prefix.eq_ignore_ascii_case("0b") || prefix.eq_ignore_ascii_case("0o") {
		return None;
	}

	let mut has_alpha = false;
	cursor.consume_while(|c| {
		if is_identifier_char(c) {
			if c.is_ascii_alphabetic() {
				has_alpha = true;
			}
			true
		} else {
			false
		}
	});

	if !has_alpha {
		cursor.restore_state(state);
		return None;
	}

	Some(Token {
		kind: TokenKind::Identifier,
		fragment: cursor.make_fragment(start_pos, start_line, start_column),
	})
}

pub fn is_identifier_start(ch: char) -> bool {
	ch.is_ascii_alphabetic() || ch == '_'
}

pub fn is_identifier_char(ch: char) -> bool {
	ch.is_ascii_alphanumeric() || ch == '_'
}

#[cfg(test)]
pub mod tests;
