// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			control::AstFunctionParameter,
			expression::{AstClosure, AstVariable},
		},
		parse::Parser,
	},
	token::{operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_closure(&mut self) -> Result<AstClosure, ValueError> {
		let token = self.consume_operator(Operator::OpenParen)?;

		let parameters = self.parse_closure_parameters()?;

		self.consume_operator(Operator::CloseParen)?;

		let body = self.parse_block()?;

		Ok(AstClosure {
			token: self.tokens.fragment(&token),
			parameters,
			body,
		})
	}

	fn parse_closure_parameters(&mut self) -> Result<Vec<AstFunctionParameter>, ValueError> {
		let mut parameters = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseParen) {
				break;
			}

			let param_token = self.consume(TokenKind::Variable)?;
			let variable = AstVariable {
				token: self.tokens.fragment(&param_token),
			};

			let type_annotation = if !self.is_eof() && self.current()?.is_operator(Operator::Colon) {
				self.consume_operator(Operator::Colon)?;
				Some(self.parse_type_annotation()?)
			} else {
				None
			};

			parameters.push(AstFunctionParameter {
				token: self.tokens.fragment(&param_token),
				variable,
				type_annotation,
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseParen) {
				break;
			}
		}

		Ok(parameters)
	}

	fn skip_type_annotation(&self, mut pos: usize) -> Option<usize> {
		if pos >= self.tokens.as_slice().len() {
			return None;
		}
		pos += 1;

		if pos >= self.tokens.as_slice().len() || !self.tokens.as_slice()[pos].is_operator(Operator::OpenParen)
		{
			return Some(pos);
		}

		let mut depth = 0;
		while pos < self.tokens.as_slice().len() {
			if self.tokens.as_slice()[pos].is_operator(Operator::OpenParen) {
				depth += 1;
			} else if self.tokens.as_slice()[pos].is_operator(Operator::CloseParen) {
				depth -= 1;
				if depth == 0 {
					return Some(pos + 1);
				}
			}
			pos += 1;
		}
		None
	}

	pub(crate) fn is_closure_pattern(&self) -> bool {
		if self.token_index >= self.tokens.as_slice().len() {
			return false;
		}

		if !self.tokens.as_slice()[self.token_index].is_operator(Operator::OpenParen) {
			return false;
		}

		let mut pos = self.token_index + 1;

		if pos < self.tokens.as_slice().len() && self.tokens.as_slice()[pos].is_operator(Operator::CloseParen) {
			pos += 1;
			return pos < self.tokens.as_slice().len()
				&& self.tokens.as_slice()[pos].is_operator(Operator::OpenCurly);
		}

		if pos < self.tokens.as_slice().len() && matches!(self.tokens.as_slice()[pos].kind, TokenKind::Variable)
		{
			pos += 1;

			if pos < self.tokens.as_slice().len()
				&& self.tokens.as_slice()[pos].is_operator(Operator::Colon)
			{
				pos += 1;

				match self.skip_type_annotation(pos) {
					Some(next) => pos = next,
					None => return false,
				}
			}

			loop {
				if pos >= self.tokens.as_slice().len() {
					return false;
				}

				if self.tokens.as_slice()[pos].is_operator(Operator::CloseParen) {
					pos += 1;
					return pos < self.tokens.as_slice().len()
						&& self.tokens.as_slice()[pos].is_operator(Operator::OpenCurly);
				}

				if self.tokens.as_slice()[pos].is_separator(Separator::Comma) {
					pos += 1;

					if pos < self.tokens.as_slice().len()
						&& matches!(self.tokens.as_slice()[pos].kind, TokenKind::Variable)
					{
						pos += 1;

						if pos < self.tokens.as_slice().len()
							&& self.tokens.as_slice()[pos].is_operator(Operator::Colon)
						{
							pos += 1;
							match self.skip_type_annotation(pos) {
								Some(next) => pos = next,
								None => return false,
							}
						}
						continue;
					}
					return false;
				}

				return false;
			}
		}

		false
	}
}

#[cfg(test)]
pub mod tests;
