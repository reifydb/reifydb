// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error, fmt};

use crate::testscript::command::{Block, Command};

mod command;
mod string;

#[derive(Debug, Clone)]
pub struct ParseError {
	pub message: String,
	pub line: u32,
	pub column: usize,
	pub input: LocatedSpan,
	pub code: String,
}

impl fmt::Display for ParseError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "Parse error at line {}:{}: {}", self.line, self.column, self.message)
	}
}

impl error::Error for ParseError {}

#[derive(Debug, Clone)]
pub struct LocatedSpan {
	column: usize,
	line: u32,
	line_text: String,
}

impl LocatedSpan {
	fn new(_line_start: usize, column: usize, line: u32, line_text: String) -> Self {
		LocatedSpan {
			column,
			line,
			line_text,
		}
	}

	pub fn location_line(&self) -> u32 {
		self.line
	}

	pub fn get_column(&self) -> usize {
		self.column
	}

	pub fn get_utf8_column(&self) -> usize {
		self.column
	}

	pub fn get_line_beginning(&self) -> &[u8] {
		self.line_text.as_bytes()
	}
}

pub(crate) fn parse(input: &str) -> Result<Vec<Block>, ParseError> {
	let mut parser = Parser::new(input);
	parser.parse_blocks()
}

struct Parser<'a> {
	input: &'a str,
	pos: usize,
	line: u32,
	column: usize,
	line_start_pos: usize,
}

impl<'a> Parser<'a> {
	fn new(input: &'a str) -> Self {
		Parser {
			input,
			pos: 0,
			line: 1,
			column: 1,
			line_start_pos: 0,
		}
	}

	fn current_char(&self) -> Option<char> {
		self.input[self.pos..].chars().next()
	}

	fn peek_char(&self) -> Option<char> {
		self.current_char()
	}

	fn peek_str(&self, n: usize) -> &str {
		let end = (self.pos + n).min(self.input.len());

		let mut safe_end = end;
		while safe_end > self.pos && !self.input.is_char_boundary(safe_end) {
			safe_end -= 1;
		}

		&self.input[self.pos..safe_end]
	}

	fn advance(&mut self) -> Option<char> {
		if let Some(ch) = self.current_char() {
			self.pos += ch.len_utf8();
			if ch == '\n' {
				self.line += 1;
				self.column = 1;
				self.line_start_pos = self.pos;
			} else {
				self.column += 1;
			}
			Some(ch)
		} else {
			None
		}
	}

	fn skip_whitespace(&mut self) {
		while let Some(ch) = self.peek_char() {
			if ch.is_whitespace() && ch != '\n' {
				self.advance();
			} else {
				break;
			}
		}
	}

	fn skip_line(&mut self) {
		while let Some(ch) = self.peek_char() {
			if ch == '\n' {
				self.advance();
				break;
			}
			self.advance();
		}
	}

	fn is_at_end(&self) -> bool {
		self.pos >= self.input.len()
	}

	fn error(&self, message: impl Into<String>) -> ParseError {
		let line_end = self.input[self.line_start_pos..]
			.find('\n')
			.map(|i| self.line_start_pos + i)
			.unwrap_or(self.input.len());
		let line_text = &self.input[self.line_start_pos..line_end];

		ParseError {
			message: message.into(),
			line: self.line,
			column: self.column,
			input: LocatedSpan::new(self.line_start_pos, self.column, self.line, line_text.to_string()),
			code: format!("{:?}", line_text),
		}
	}

	fn parse_blocks(&mut self) -> Result<Vec<Block>, ParseError> {
		let mut blocks = Vec::new();

		while !self.is_at_end() {
			if let Some(block) = self.parse_block()? {
				blocks.push(block);
			}
		}

		Ok(blocks)
	}

	fn parse_block(&mut self) -> Result<Option<Block>, ParseError> {
		let line_number = self.line;
		let literal_start = self.pos;

		let commands = self.parse_commands()?;

		let literal_end = self.pos;
		let literal = self.input[literal_start..literal_end].to_string();

		if self.is_at_end() && commands.is_empty() {
			return Ok(Some(Block {
				literal,
				commands,
				line_number,
			}));
		}

		if commands.is_empty() {
			return Ok(None);
		}

		if !self.parse_separator()? {
			return Err(self.error("Expected --- separator"));
		}

		self.parse_output()?;

		Ok(Some(Block {
			literal,
			commands,
			line_number,
		}))
	}

	fn parse_commands(&mut self) -> Result<Vec<Command>, ParseError> {
		let mut commands = Vec::new();

		loop {
			if self.skip_empty_or_comment_line() {
				continue;
			}

			if self.is_at_end() {
				break;
			}

			if self.peek_str(3) == "---" && !commands.is_empty() {
				break;
			}

			if let Some(ch) = self.peek_char()
				&& ch.is_whitespace() && ch != '\n'
			{
				return Err(self.error("Command cannot start with whitespace"));
			}

			match self.parse_command() {
				Ok(cmd) => commands.push(cmd),
				Err(e) => {
					if self.peek_str(3) == "---" && commands.is_empty() {
						return Err(e);
					}
					return Err(e);
				}
			}
		}

		Ok(commands)
	}

	fn skip_empty_or_comment_line(&mut self) -> bool {
		let saved_pos = self.pos;

		self.skip_whitespace();

		if self.peek_char() == Some('#') || self.peek_str(2) == "//" {
			self.skip_line();
			return true;
		}

		if self.peek_char() == Some('\n') {
			self.advance();
			return true;
		}

		self.pos = saved_pos;
		false
	}

	fn parse_separator(&mut self) -> Result<bool, ParseError> {
		if self.peek_str(3) != "---" {
			return Ok(false);
		}

		self.advance();
		self.advance();
		self.advance();

		match self.peek_char() {
			Some('\r') => {
				self.advance();
				if self.peek_char() == Some('\n') {
					self.advance();
				}
				Ok(true)
			}
			Some('\n') => {
				self.advance();
				Ok(true)
			}
			None => Ok(true),
			_ => Err(self.error("Separator must be followed by newline or EOF")),
		}
	}

	fn parse_output(&mut self) -> Result<(), ParseError> {
		if self.peek_char() == Some('\n') || self.is_at_end() {
			if self.peek_char() == Some('\n') {
				self.advance();
			}
			return Ok(());
		}

		let mut last_was_newline = false;
		while !self.is_at_end() {
			let ch = self.advance().unwrap();
			if ch == '\n' {
				if last_was_newline {
					break;
				}
				last_was_newline = true;
			} else {
				last_was_newline = false;
			}
		}

		Ok(())
	}

	fn parse_line_continuation(&mut self) -> Result<String, ParseError> {
		let mut result = String::new();

		loop {
			while let Some(ch) = self.peek_char() {
				if ch == '\n' {
					break;
				}
				result.push(ch);
				self.advance();
			}

			if result.ends_with('\\') {
				result.pop();
				if self.peek_char() == Some('\n') {
					self.advance();
					continue;
				}
			}

			if self.peek_char() == Some('\n') {
				self.advance();
			}

			break;
		}

		Ok(result)
	}
}

#[cfg(test)]
pub(crate) mod tests;
