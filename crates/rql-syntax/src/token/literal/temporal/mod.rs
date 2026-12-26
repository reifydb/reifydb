// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::token::{
	cursor::Cursor,
	token::{Literal, Token, TokenKind},
};

pub fn scan_temporal(cursor: &mut Cursor<'_>) -> Option<Token<TokenKind>> {
	if cursor.peek() != Some('@') {
		return None;
	}

	let state = cursor.save_state();
	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	cursor.consume();

	let content = cursor.consume_while(|c| {
		c.is_ascii_alphanumeric() || c == '-' || c == ':' || c == '.' || c == '+' || c == '/' || c == 'T'
	});

	if content.is_empty() {
		cursor.restore_state(state);
		return None;
	}

	let temporal_start = start_pos + 1;

	Some(Token {
		kind: TokenKind::Literal(Literal::Temporal),
		span: cursor.make_span(temporal_start, start_line, start_column + 1),
	})
}

#[cfg(test)]
pub mod tests;
