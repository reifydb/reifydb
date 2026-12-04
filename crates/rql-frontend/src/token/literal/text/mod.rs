// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::token::{
	cursor::Cursor,
	token::{Literal, Token, TokenKind},
};

pub fn scan_text<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	let quote = cursor.peek()?;
	if quote != '\'' && quote != '"' {
		return None;
	}

	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	cursor.consume();

	let text_start = cursor.pos();

	while let Some(ch) = cursor.peek() {
		if ch == quote {
			let text_end = cursor.pos();
			cursor.consume();

			return Some(Token {
				kind: TokenKind::Literal(Literal::Text),
				fragment: cursor.make_utf8_fragment(
					text_start,
					text_end,
					start_line,
					start_column + 1,
					start_pos,
				),
			});
		}

		cursor.consume();
	}

	None
}

#[cfg(test)]
pub mod tests;
