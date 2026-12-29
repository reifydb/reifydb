// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::testscript::parser::{ParseError, Parser};

impl<'a> Parser<'a> {
	pub(crate) fn parse_string(&mut self) -> Result<String, ParseError> {
		match self.peek_char() {
			Some('\'') => self.parse_quoted_string('\''),
			Some('"') => self.parse_quoted_string('"'),
			_ => self.parse_unquoted_string(),
		}
	}

	fn parse_unquoted_string(&mut self) -> Result<String, ParseError> {
		let mut result = String::new();

		match self.peek_char() {
			Some(ch) if ch.is_alphanumeric() || ch == '_' => {
				result.push(ch);
				self.advance();
			}
			_ => return Err(self.error("Expected string")),
		}

		while let Some(ch) = self.peek_char() {
			if ch.is_alphanumeric() || "_-./@".contains(ch) {
				result.push(ch);
				self.advance();
			} else {
				break;
			}
		}

		Ok(result)
	}

	fn parse_quoted_string(&mut self, quote: char) -> Result<String, ParseError> {
		let mut result = String::new();

		if self.peek_char() != Some(quote) {
			return Err(self.error(format!("Expected {} quote", quote)));
		}
		self.advance();

		while let Some(ch) = self.peek_char() {
			if ch == quote {
				self.advance();
				return Ok(result);
			} else if ch == '\\' {
				self.advance();
				match self.peek_char() {
					Some('\'') => {
						result.push('\'');
						self.advance();
					}
					Some('"') => {
						result.push('"');
						self.advance();
					}
					Some('\\') => {
						result.push('\\');
						self.advance();
					}
					Some('0') => {
						result.push('\0');
						self.advance();
					}
					Some('n') => {
						result.push('\n');
						self.advance();
					}
					Some('r') => {
						result.push('\r');
						self.advance();
					}
					Some('t') => {
						result.push('\t');
						self.advance();
					}
					Some('x') => {
						self.advance();
						let hex = self.parse_hex_digits(2, 2)?;
						let byte = u8::from_str_radix(&hex, 16)
							.map_err(|_| self.error("Invalid hex escape"))?;
						result.push(char::from(byte));
					}
					Some('u') => {
						self.advance();
						if self.peek_char() != Some('{') {
							return Err(self.error("Expected { after \\u"));
						}
						self.advance();
						let hex = self.parse_hex_digits(1, 6)?;
						if self.peek_char() != Some('}') {
							return Err(self.error("Expected } after unicode escape"));
						}
						self.advance();
						let codepoint = u32::from_str_radix(&hex, 16)
							.map_err(|_| self.error("Invalid unicode escape"))?;
						let ch = char::from_u32(codepoint)
							.ok_or_else(|| self.error("Invalid unicode codepoint"))?;
						result.push(ch);
					}
					_ => {
						return Err(self.error("Invalid escape sequence"));
					}
				}
			} else {
				result.push(ch);
				self.advance();
			}
		}

		Err(self.error(format!("Unterminated string (missing {})", quote)))
	}

	fn parse_hex_digits(&mut self, min: usize, max: usize) -> Result<String, ParseError> {
		let mut hex = String::new();
		for i in 0..max {
			match self.peek_char() {
				Some(ch) if ch.is_ascii_hexdigit() => {
					hex.push(ch);
					self.advance();
				}
				_ => {
					if i < min {
						return Err(self.error(format!("Expected at least {} hex digits", min)));
					}
					break;
				}
			}
		}
		if hex.len() < min {
			return Err(self.error(format!("Expected at least {} hex digits", min)));
		}
		Ok(hex)
	}
}
