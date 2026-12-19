// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

pub mod cursor;
pub mod identifier;
pub mod keyword;
pub mod literal;
pub mod operator;
pub mod separator;
#[allow(clippy::module_inception)]
pub mod token;
pub mod variable;

use cursor::Cursor;
use identifier::{is_identifier_char, is_identifier_start};
use reifydb_value::{fragment::Fragment, value::system_columns::SystemColumn};
use token::{Token, TokenKind};
use variable::scan_variable;

use crate::{
	bump::{Bump, BumpVec},
	token::{
		identifier::{scan_digit_starting_identifier, scan_identifier, scan_quoted_identifier},
		keyword::scan_keyword,
		literal::scan_literal,
		operator::scan_operator,
		separator::scan_separator,
	},
};

fn scan_system_column<'b>(cursor: &mut Cursor<'b>) -> Option<Token<'b>> {
	if cursor.peek() != Some('#') {
		return None;
	}

	let state = cursor.save_state();
	let start_pos = cursor.pos();
	let start_line = cursor.line();
	let start_column = cursor.column();

	cursor.consume();

	if let Some(ch) = cursor.peek()
		&& is_identifier_start(ch)
	{
		cursor.consume_while(is_identifier_char);
		let fragment = cursor.make_fragment(start_pos, start_line, start_column);
		if SystemColumn::from_name(fragment.text()).is_some() {
			return Some(Token {
				kind: TokenKind::SystemColumn,
				fragment,
			});
		}
	}

	cursor.restore_state(state);
	None
}

pub fn tokenize<'b>(bump: &'b Bump, source: &'b Arc<str>) -> Result<BumpVec<'b, Token<'b>>, ValueError> {
	let input: &'b str = source;
	let mut cursor = Cursor::new(source);

	let estimated_tokens = (input.len() / 6).clamp(8, 2048);
	let mut tokens = BumpVec::with_capacity_in(estimated_tokens, bump);

	while !cursor.is_eof() {
		cursor.skip_whitespace();

		if cursor.is_eof() {
			break;
		}

		let token = match cursor.peek() {
			Some(ch) => match ch {
				'$' => scan_variable(&mut cursor),

				'#' => scan_system_column(&mut cursor).or_else(|| scan_literal(&mut cursor)),

				'`' => scan_quoted_identifier(&mut cursor),

				'\'' | '"' => scan_literal(&mut cursor),

				'0'..='9' => {
					let state = cursor.save_state();
					match scan_literal(&mut cursor) {
						Some(tok) => {
							if cursor.peek().is_some_and(|c| c.is_ascii_alphabetic()) {
								let num_state = cursor.save_state();
								cursor.restore_state(state);
								scan_digit_starting_identifier(&mut cursor).or_else(
									|| {
										cursor.restore_state(num_state);
										Some(tok)
									},
								)
							} else {
								Some(tok)
							}
						}
						None => {
							cursor.restore_state(state);
							scan_digit_starting_identifier(&mut cursor)
						}
					}
				}

				'.' => {
					if cursor.peek_ahead(1).is_some_and(|ch| ch.is_ascii_digit()) {
						scan_literal(&mut cursor).or_else(|| scan_operator(&mut cursor))
					} else {
						scan_operator(&mut cursor).or_else(|| scan_literal(&mut cursor))
					}
				}

				'(' | ')' | '[' | ']' | '{' | '}' | '+' | '*' | '/' | '^' | '%' | '?' => {
					scan_operator(&mut cursor)
				}

				'<' | '>' | ':' | '&' | '|' | '=' | '!' => scan_operator(&mut cursor),

				'-' => scan_operator(&mut cursor).or_else(|| scan_literal(&mut cursor)),

				',' | ';' => scan_separator(&mut cursor),

				'a'..='z' | 'A'..='Z' | '_' => scan_keyword(&mut cursor)
					.or_else(|| scan_literal(&mut cursor))
					.or_else(|| scan_operator(&mut cursor))
					.or_else(|| scan_identifier(&mut cursor)),

				_ => scan_literal(&mut cursor)
					.or_else(|| scan_operator(&mut cursor))
					.or_else(|| scan_variable(&mut cursor))
					.or_else(|| scan_identifier(&mut cursor))
					.or_else(|| scan_separator(&mut cursor)),
			},
			None => None,
		};

		match token {
			Some(tok) => tokens.push(tok),
			None => {
				let ch = cursor.peek().unwrap_or('?');
				let message = format!(
					"Unexpected character '{}' at line {}, column {}",
					ch,
					cursor.line(),
					cursor.column()
				);
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::TokenizeError {
						message: message.clone(),
					},
					message,
					fragment: Fragment::None,
				}));
			}
		}
	}

	Ok(tokens)
}

#[cfg(test)]
pub mod tests;
