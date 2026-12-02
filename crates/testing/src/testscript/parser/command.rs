// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use crate::testscript::{
	command::{Argument, Command},
	parser::{ParseError, Parser},
};

impl<'a> Parser<'a> {
	pub(crate) fn parse_command(&mut self) -> Result<Command, ParseError> {
		let line_number = self.line;

		let silent = if self.peek_char() == Some('(') {
			self.advance();
			self.skip_whitespace();
			true
		} else {
			false
		};

		let mut tags = HashSet::new();
		let mut prefix = None;

		let saved_pos = self.pos;
		self.skip_whitespace();
		if let Ok(s) = self.parse_string() {
			self.skip_whitespace();
			if self.peek_char() == Some(':') {
				self.advance();
				self.skip_whitespace();
				prefix = Some(s);
			} else {
				self.pos = saved_pos;
			}
		}

		self.skip_whitespace();
		if let Some(parsed_tags) = self.parse_taglist()? {
			tags.extend(parsed_tags);
		}
		self.skip_whitespace();

		let fail = if self.peek_char() == Some('!') {
			self.advance();
			self.skip_whitespace();
			true
		} else {
			false
		};

		if self.peek_char() == Some('>') {
			self.advance();
			self.skip_whitespace();

			let fail = if !fail && self.peek_char() == Some('!') {
				self.advance();
				self.skip_whitespace();
				true
			} else {
				fail
			};
			let name = self.parse_line_continuation()?;
			return Ok(Command {
				name,
				args: Vec::new(),
				tags,
				prefix,
				silent,
				fail,
				line_number,
			});
		}

		self.skip_whitespace();
		let name = self.parse_string().map_err(|_| self.error("Expected command name"))?;

		let mut args = Vec::new();
		loop {
			self.skip_whitespace();
			if self.peek_char() == Some('[')
				&& let Some(parsed_tags) = self.parse_taglist()?
			{
				tags.extend(parsed_tags);
				break;
			}

			if silent && self.peek_char() == Some(')') {
				break;
			}

			if self.peek_char() == Some('#') || self.peek_str(2) == "//" {
				break;
			}

			if self.peek_char() == Some('\n') || self.is_at_end() {
				break;
			}

			let saved_pos = self.pos;
			let saved_line = self.line;
			let saved_column = self.column;
			let saved_line_start = self.line_start_pos;
			match self.parse_argument() {
				Ok(arg) => args.push(arg),
				Err(_) => {
					self.pos = saved_pos;
					self.line = saved_line;
					self.column = saved_column;
					self.line_start_pos = saved_line_start;
					break;
				}
			}
		}

		if silent {
			self.skip_whitespace();
			if self.peek_char() != Some(')') {
				return Err(self.error("Expected closing ) for silent command"));
			}
			self.advance();
		}

		self.skip_whitespace();
		if self.peek_char() == Some('#') || self.peek_str(2) == "//" {
			self.skip_line();
		} else if self.peek_char() == Some('\n') {
			self.advance();
		} else if !self.is_at_end() {
			return Err(self.error("Expected end of line"));
		}

		Ok(Command {
			name,
			args,
			tags,
			prefix,
			silent,
			fail,
			line_number,
		})
	}

	fn parse_argument(&mut self) -> Result<Argument, ParseError> {
		let saved_pos = self.pos;
		let saved_line = self.line;
		let saved_column = self.column;
		let saved_line_start = self.line_start_pos;

		self.skip_whitespace();
		if let Ok(key) = self.parse_string() {
			if self.peek_char() == Some('=') {
				self.advance();

				let value = if matches!(self.peek_char(), Some(ch) if ch.is_whitespace())
					|| matches!(self.peek_char(), Some('[' | ')' | '#'))
					|| self.peek_char().is_none() || self.peek_str(2) == "//"
				{
					String::new()
				} else {
					match self.parse_string() {
						Ok(v) => v,
						Err(_) => {
							let check_pos = self.pos;
							let check_line = self.line;
							let check_column = self.column;
							let check_line_start = self.line_start_pos;

							if self.parse_string().is_ok() {
								if self.peek_char() == Some('=') {
									self.pos = check_pos;
									self.line = check_line;
									self.column = check_column;
									self.line_start_pos = check_line_start;
									String::new()
								} else {
									self.pos = saved_pos;
									self.line = saved_line;
									self.column = saved_column;
									self.line_start_pos = saved_line_start;
									return Err(self.error(
										"Expected argument value after =",
									));
								}
							} else {
								self.pos = saved_pos;
								self.line = saved_line;
								self.column = saved_column;
								self.line_start_pos = saved_line_start;
								return Err(
									self.error("Expected argument value after =")
								);
							}
						}
					}
				};
				return Ok(Argument {
					key: Some(key),
					value,
				});
			}

			return Ok(Argument {
				key: None,
				value: key,
			});
		}

		self.pos = saved_pos;
		Err(self.error("Expected argument"))
	}

	fn parse_taglist(&mut self) -> Result<Option<HashSet<String>>, ParseError> {
		if self.peek_char() != Some('[') {
			return Ok(None);
		}

		self.advance();
		let mut tags = HashSet::new();

		loop {
			self.skip_whitespace();

			if self.peek_char() == Some(']') {
				if tags.is_empty() {
					return Err(self.error("Empty tag list"));
				}
				self.advance();
				break;
			}

			self.skip_whitespace();
			let tag = self.parse_string().map_err(|_| self.error("Expected tag name"))?;
			tags.insert(tag);

			self.skip_whitespace();
			if self.peek_char() == Some(',') {
				self.advance();
				self.skip_whitespace();
			} else if self.peek_char() == Some(' ') {
				self.skip_whitespace();
			}
		}

		Ok(Some(tags))
	}
}
