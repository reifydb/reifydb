// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::token::{
	cursor::Cursor,
	identifier::is_identifier_char,
	token::{Literal, Token, TokenKind},
};

pub fn scan_number<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	if cursor.peek_str(2).eq_ignore_ascii_case("0x") {
		cursor.consume();
		cursor.consume();
		let hex_part = cursor.consume_while(|c| c.is_ascii_hexdigit() || c == '_');
		if !hex_part.is_empty()
			&& !hex_part.starts_with('_')
			&& !hex_part.ends_with('_')
			&& !hex_part.contains("__")
		{
			return Some(Token {
				kind: TokenKind::Literal(Literal::Number),
				fragment: cursor.make_fragment(start_pos, start_line, start_column),
			});
		}
		return None;
	}

	if cursor.peek_str(2).eq_ignore_ascii_case("0b") {
		cursor.consume();
		cursor.consume();
		let bin_part = cursor.consume_while(|c| c == '0' || c == '1' || c == '_');
		if !bin_part.is_empty()
			&& !bin_part.starts_with('_')
			&& !bin_part.ends_with('_')
			&& !bin_part.contains("__")
		{
			return Some(Token {
				kind: TokenKind::Literal(Literal::Number),
				fragment: cursor.make_fragment(start_pos, start_line, start_column),
			});
		}
		return None;
	}

	if cursor.peek_str(2).eq_ignore_ascii_case("0o") {
		cursor.consume();
		cursor.consume();
		let oct_part = cursor.consume_while(|c| ('0'..='7').contains(&c) || c == '_');
		if !oct_part.is_empty()
			&& !oct_part.starts_with('_')
			&& !oct_part.ends_with('_')
			&& !oct_part.contains("__")
		{
			return Some(Token {
				kind: TokenKind::Literal(Literal::Number),
				fragment: cursor.make_fragment(start_pos, start_line, start_column),
			});
		}
		return None;
	}

	let state = cursor.save_state();

	let has_leading_dot = cursor.peek() == Some('.');
	if has_leading_dot {
		cursor.consume();
		if !cursor.peek().is_some_and(|c| c.is_ascii_digit()) {
			cursor.restore_state(state);
			return None;
		}
	} else if !cursor.peek().is_some_and(|c| c.is_ascii_digit()) {
		return None;
	}

	if !has_leading_dot {
		cursor.consume_while(|c| c.is_ascii_digit() || c == '_');
	}

	if cursor.peek() == Some('.') && !has_leading_dot {
		if cursor.peek_ahead(1).is_some_and(|c| c.is_ascii_digit()) {
			cursor.consume();
			cursor.consume_while(|c| c.is_ascii_digit() || c == '_');
		}
	} else if has_leading_dot {
		cursor.consume_while(|c| c.is_ascii_digit() || c == '_');
	}

	if let Some(e) = cursor.peek()
		&& (e == 'e' || e == 'E')
	{
		cursor.consume();
		if let Some(sign) = cursor.peek()
			&& (sign == '+' || sign == '-')
		{
			cursor.consume();
		}
		let exp_part = cursor.consume_while(|c| c.is_ascii_digit() || c == '_');
		if exp_part.is_empty() {
			cursor.restore_state(state);
			return None;
		}
	}

	if cursor.pos() == start_pos {
		return None;
	}

	if has_leading_dot && cursor.peek().is_some_and(is_identifier_char) {
		cursor.restore_state(state);
		return None;
	}

	Some(Token {
		kind: TokenKind::Literal(Literal::Number),
		fragment: cursor.make_fragment(start_pos, start_line, start_column),
	})
}

#[cfg(test)]
pub mod tests;
