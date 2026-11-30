// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{
	cursor::Cursor,
	identifier::{is_identifier_char, is_identifier_start},
	token::{Token, TokenKind},
};

pub fn scan_variable<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	if cursor.peek() != Some('$') {
		return None;
	}

	let state = cursor.save_state();
	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	cursor.consume();

	if let Some(ch) = cursor.peek()
		&& (is_identifier_start(ch) || ch.is_ascii_digit())
	{
		cursor.consume_while(is_identifier_char);
		return Some(Token {
			kind: TokenKind::Variable,
			fragment: cursor.make_fragment(start_pos, start_line, start_column),
		});
	}

	cursor.restore_state(state);
	None
}

#[cfg(test)]
pub mod tests;
