// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::AstVariant,
			handler::{AstCreateEvent, AstCreateHandler, AstCreateMigration},
		},
		identifier::{MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier},
		parse::Parser,
	},
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_event(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name_frag = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let sumtype_ident = if namespace.is_empty() {
			MaybeQualifiedSumTypeIdentifier::new(name_frag)
		} else {
			MaybeQualifiedSumTypeIdentifier::new(name_frag).with_namespace(namespace)
		};

		self.consume_operator(Operator::OpenCurly)?;
		let mut variants = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let variant_name = self.parse_identifier_with_hyphens()?.into_fragment();

			let columns = if !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly) {
				self.parse_columns()?
			} else {
				Vec::new()
			};

			variants.push(AstVariant {
				name: variant_name,
				columns,
			});

			self.skip_new_line()?;
			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
				self.skip_new_line()?;
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Event(AstCreateEvent {
			token: self.tokens.fragment(&token),
			name: sumtype_ident,
			variants,
		}))
	}

	pub(crate) fn parse_handler(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name_frag = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let handler_name = MaybeQualifiedTableIdentifier::new(name_frag).with_namespace(namespace);

		self.consume_keyword(Keyword::On)?;

		let mut event_segments = self.parse_double_colon_separated_identifiers()?;

		let on_variant = event_segments.pop().unwrap().into_fragment();

		let event_name_frag = event_segments.pop().unwrap().into_fragment();

		let event_namespace: Vec<_> = event_segments.into_iter().map(|s| s.into_fragment()).collect();
		let on_event = if event_namespace.is_empty() {
			MaybeQualifiedSumTypeIdentifier::new(event_name_frag)
		} else {
			MaybeQualifiedSumTypeIdentifier::new(event_name_frag).with_namespace(event_namespace)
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

		Ok(AstCreate::Handler(AstCreateHandler {
			token: self.tokens.fragment(&token),
			name: handler_name,
			on_event,
			on_variant,
			body,
			body_source,
		}))
	}

	pub(crate) fn parse_migration(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let name = match &self.current()?.kind {
			TokenKind::Literal(Literal::Text) => {
				let text = self.current().map(|t| self.tokens.text(&t).to_string())?;
				self.advance()?;
				text
			}
			_ => {
				let fragment = self.current().map(|t| self.tokens.fragment(&t))?;
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "migration name as string literal".to_string(),
					},
					message: format!(
						"Expected migration name as string literal, got {}",
						fragment.text()
					),
					fragment,
				}));
			}
		};

		self.consume_operator(Operator::OpenCurly)?;
		let body_start_pos = self.token_index;

		let mut depth = 1u32;
		while depth > 0 {
			if self.is_eof() {
				let fragment = self.tokens.fragment(&self.tokens.as_slice()[body_start_pos]);
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "closing '}'".to_string(),
					},
					message: "Unexpected end of input while parsing migration body".to_string(),
					fragment,
				}));
			}
			match self.current()?.kind {
				TokenKind::Operator(Operator::OpenCurly) => {
					depth += 1;
					self.advance()?;
				}
				TokenKind::Operator(Operator::CloseCurly) => {
					depth -= 1;
					if depth > 0 {
						self.advance()?;
					}
				}
				_ => {
					self.advance()?;
				}
			}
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

		let rollback_body_source = if (self.consume_if(TokenKind::Keyword(Keyword::Rollback))?).is_some() {
			self.consume_operator(Operator::OpenCurly)?;
			let rb_start_pos = self.token_index;

			let mut depth = 1u32;
			while depth > 0 {
				if self.is_eof() {
					let fragment = self.tokens.fragment(&self.tokens.as_slice()[rb_start_pos]);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "closing '}'".to_string(),
						},
						message: "Unexpected end of input while parsing rollback body"
							.to_string(),
						fragment,
					}));
				}
				match self.current()?.kind {
					TokenKind::Operator(Operator::OpenCurly) => {
						depth += 1;
						self.advance()?;
					}
					TokenKind::Operator(Operator::CloseCurly) => {
						depth -= 1;
						if depth > 0 {
							self.advance()?;
						}
					}
					_ => {
						self.advance()?;
					}
				}
			}

			let rb_end_pos = self.token_index;
			let rb_source = if rb_start_pos < rb_end_pos {
				let start = self.tokens.as_slice()[rb_start_pos].span.outer_start as usize;
				let end = self.tokens.as_slice()[rb_end_pos - 1].span.outer_start as usize
					+ self.tokens.text(&self.tokens.as_slice()[rb_end_pos - 1]).len();
				self.tokens.source()[start..end].trim().to_string()
			} else {
				String::new()
			};

			self.consume_operator(Operator::CloseCurly)?;
			Some(rb_source)
		} else {
			None
		};

		Ok(AstCreate::Migration(AstCreateMigration {
			token: self.tokens.fragment(&token),
			name,
			body_source,
			rollback_body_source,
		}))
	}
}
