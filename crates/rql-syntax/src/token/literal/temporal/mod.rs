// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::token::{
	cursor::Cursor,
	token::{Literal, Token, TokenKind},
};

pub fn scan_temporal<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	if cursor.peek() != Some('@') {
		return None;
	}

	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	cursor.consume();

	let content = cursor.consume_while(|c| {
		c.is_ascii_alphanumeric() || c == '-' || c == ':' || c == '.' || c == '+' || c == '/' || c == 'T'
	});

	if content.is_empty() {
		return None;
	}

	let temporal_start = start_pos + 1;

	Some(Token {
		kind: TokenKind::Literal(Literal::Temporal),
		fragment: cursor.make_fragment(temporal_start, start_line, start_column + 1),
	})
}

#[cfg(test)]
pub mod tests;
