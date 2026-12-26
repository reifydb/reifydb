// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::{AstCreateProcedure, AstCreateTest, AstProcedureParam, AstRunAs},
		},
		identifier::{MaybeQualifiedProcedureIdentifier, MaybeQualifiedTestIdentifier},
		parse::{
			Parser,
			create::{duplicate_run_as, unexpected_option},
		},
	},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_procedure(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		let proc_ident = MaybeQualifiedProcedureIdentifier::new(name).with_namespace(namespace);

		let params = if self.current()?.is_operator(Operator::OpenCurly) {
			self.parse_procedure_params()?
		} else {
			Vec::new()
		};

		let run_as = self.parse_procedure_with()?;

		self.consume_operator(Operator::As)?;

		self.consume_operator(Operator::OpenCurly)?;

		let body_start_pos = self.token_index;

		let mut body = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			body.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				continue;
			}

			self.consume_if(TokenKind::Separator(Separator::NewLine))?;
			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens.as_slice()[body_start_pos].span.outer_start as usize;
			let end = self.tokens.as_slice()[body_end_pos - 1].span.outer_end as usize;
			self.tokens.source()[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Procedure(AstCreateProcedure {
			token: self.tokens.fragment(&token),
			name: proc_ident,
			params,
			body,
			body_source,
			is_test: false,
			run_as,
		}))
	}

	pub(crate) fn parse_test_procedure(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		let proc_ident = MaybeQualifiedProcedureIdentifier::new(name).with_namespace(namespace);

		let params = if self.current()?.is_operator(Operator::OpenCurly) {
			self.parse_procedure_params()?
		} else {
			Vec::new()
		};

		let run_as = self.parse_procedure_with()?;

		self.consume_operator(Operator::As)?;

		self.consume_operator(Operator::OpenCurly)?;

		let body_start_pos = self.token_index;

		let mut body = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			body.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				continue;
			}

			self.consume_if(TokenKind::Separator(Separator::NewLine))?;
			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens.as_slice()[body_start_pos].span.outer_start as usize;
			let end = self.tokens.as_slice()[body_end_pos - 1].span.outer_end as usize;
			self.tokens.source()[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Procedure(AstCreateProcedure {
			token: self.tokens.fragment(&token),
			name: proc_ident,
			params,
			body,
			body_source,
			is_test: true,
			run_as,
		}))
	}

	pub(crate) fn parse_test(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		let test_ident = MaybeQualifiedTestIdentifier::new(name).with_namespace(namespace);

		let cases = if !self.is_eof() && self.current()?.kind == TokenKind::Operator(Operator::OpenBracket) {
			let params_start_pos = self.token_index;
			let mut depth = 0u32;
			loop {
				if self.is_eof() {
					return Err(AstError::UnexpectedEof.into());
				}
				let tok = &self.tokens.as_slice()[self.token_index];
				match tok.kind {
					TokenKind::Operator(Operator::OpenBracket) => depth += 1,
					TokenKind::Operator(Operator::CloseBracket) => {
						depth -= 1;
						if depth == 0 {
							self.token_index += 1;
							break;
						}
					}
					_ => {}
				}
				self.token_index += 1;
			}
			let params_end_pos = self.token_index;

			let start = self.tokens.as_slice()[params_start_pos].span.outer_start as usize;
			let end = self.tokens.as_slice()[params_end_pos - 1].span.outer_start as usize
				+ self.tokens.text(&self.tokens.as_slice()[params_end_pos - 1]).len();
			Some(self.tokens.source()[start..end].to_string())
		} else {
			None
		};

		self.consume_operator(Operator::OpenCurly)?;

		let body_start_pos = self.token_index;

		let mut body = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			body.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				continue;
			}

			self.consume_if(TokenKind::Separator(Separator::NewLine))?;
			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens.as_slice()[body_start_pos].span.outer_start as usize;
			let end = self.tokens.as_slice()[body_end_pos - 1].span.outer_end as usize;
			self.tokens.source()[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Test(AstCreateTest {
			token: self.tokens.fragment(&token),
			name: test_ident,
			cases,
			body,
			body_source,
		}))
	}

	fn parse_procedure_with(&mut self) -> Result<AstRunAs, ValueError> {
		if self.consume_if(TokenKind::Keyword(Keyword::With))?.is_none() {
			return Ok(AstRunAs::default());
		}
		self.consume_operator(Operator::OpenCurly)?;

		let mut run_as: Option<AstRunAs> = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match self.tokens.text(&key) {
				"run_as" => {
					if run_as.is_some() {
						return Err(duplicate_run_as(&self.tokens, &key));
					}
					let value = self.current()?;
					if value.kind != TokenKind::Identifier {
						return Err(unexpected_option(
							&self.tokens,
							&value,
							"`system` or `caller`",
						));
					}
					let value = self.consume_identifier()?;
					run_as = Some(match self.tokens.text(&value) {
						"system" => AstRunAs::System,
						"caller" => AstRunAs::Caller,
						_ => {
							return Err(unexpected_option(
								&self.tokens,
								&value,
								"`system` or `caller`",
							));
						}
					});
				}
				_ => return Err(unexpected_option(&self.tokens, &key, "`run_as`")),
			}

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(run_as.unwrap_or_default())
	}

	fn parse_procedure_params(&mut self) -> Result<Vec<AstProcedureParam>, ValueError> {
		let mut params = Vec::new();
		self.consume_operator(Operator::OpenCurly)?;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let name = self.parse_identifier_with_hyphens()?.into_fragment();
			self.consume_operator(Operator::Colon)?;
			let param_type = self.parse_type()?;

			params.push(AstProcedureParam {
				name,
				param_type,
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;
		Ok(params)
	}
}
