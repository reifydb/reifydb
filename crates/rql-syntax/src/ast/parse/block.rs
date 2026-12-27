// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::take;

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::{
	ast::{
		ast::{AstStatement, control::AstBlock},
		parse::{Parser, is_block_terminated},
	},
	token::{operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_block(&mut self) -> Result<AstBlock, ValueError> {
		let token = self.consume_operator(Operator::OpenCurly)?;

		let mut statements = Vec::new();
		loop {
			self.skip_new_line()?;

			if self.is_eof() {
				let fragment = self.tokens.fragment(&token);
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "expected '}' to close block".to_string(),
					},
					message: format!(
						"Unexpected token: expected {}, got {}",
						"expected '}' to close block",
						fragment.text()
					),
					fragment,
				}));
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let siblings = take(&mut self.tree_depth);
			let stmt = self.parse_block_statement()?;
			self.tree_depth = self.tree_depth.max(siblings);
			if !stmt.is_empty() {
				statements.push(stmt);
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstBlock {
			token: self.tokens.fragment(&token),
			statements,
		})
	}

	pub(crate) fn parse_block_statement(&mut self) -> Result<AstStatement, ValueError> {
		self.count_statement()?;
		let mut nodes = Vec::with_capacity(1);
		let mut has_pipes = false;

		loop {
			if self.is_eof() {
				break;
			}

			if let Ok(current) = self.current() {
				if current.is_operator(Operator::CloseCurly) {
					break;
				}
				if current.is_separator(Separator::Semicolon) {
					self.advance()?;
					break;
				}
			}

			let node = self.parse_stage()?;
			let ends_statement = is_block_terminated(&node);
			nodes.push(node);

			if ends_statement && !self.current_is_operator(Operator::Pipe) {
				self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
				break;
			}

			if !self.is_eof()
				&& let Ok(current) = self.current()
			{
				if current.is_operator(Operator::CloseCurly) {
					break;
				}
				if current.is_separator(Separator::Semicolon) {
					self.advance()?;
					break;
				}
				if current.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
				} else {
					self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				}
			}
		}

		Ok(AstStatement {
			nodes,
			has_pipes,
			is_output: false,
			rql: Fragment::None,
		})
	}
}
