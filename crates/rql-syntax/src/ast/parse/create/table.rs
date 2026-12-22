// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::{AstCreateRingBuffer, AstCreateTable, AstPartitionColumn, AstTimeDeclaration},
		},
		identifier::{MaybeQualifiedRingBufferIdentifier, MaybeQualifiedTableIdentifier},
		parse::{
			Parser,
			create::{
				EVICTION_REASONS, ParsedEviction, RINGBUFFER_NON_IDENTIFIER_KEYS, RINGBUFFER_WITH_KEYS,
				TABLE_WITH_KEYS, apply_ttl_eviction, reject_repeated_key,
			},
		},
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_table(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let if_not_exists = if (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			true
		} else {
			false
		};

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let table = MaybeQualifiedTableIdentifier::new(name).with_namespace(namespace);

		let mut settings = None;
		let mut durability = None;
		let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
		let mut time_declaration = AstTimeDeclaration::default();
		let mut eviction = None;

		if self.consume_if(TokenKind::Keyword(Keyword::With))?.is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			let mut seen = Vec::new();
			loop {
				self.skip_new_line()?;

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}

				let key = self.consume_identifier()?;
				self.consume_operator(Operator::Colon)?;

				reject_repeated_key(&self.tokens, &mut seen, &key)?;
				match self.tokens.text(&key) {
					"row" => {
						settings = Some(self.parse_row_config()?);
					}
					"durability" => {
						durability = Some(self.parse_durability()?);
					}
					"partition" => {
						partition_by = self.parse_partition_config()?;
					}
					"time" => {
						time_declaration = self.parse_time_declaration()?;
					}
					"eviction" => {
						eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
					}
					_other => {
						let fragment = self.tokens.fragment(&key);
						return Err(ValueError::from(TypeError::Ast {
							kind: AstErrorKind::UnexpectedToken {
								expected: TABLE_WITH_KEYS.to_string(),
							},
							message: format!(
								"expected {}, found `{}`",
								TABLE_WITH_KEYS,
								fragment.text()
							),
							fragment,
						}));
					}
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
		}

		apply_ttl_eviction(&self.tokens, &mut settings, eviction)?;

		Ok(AstCreate::Table(AstCreateTable {
			token: self.tokens.fragment(&token),
			table,
			if_not_exists,
			columns,
			partition_by,
			settings,
			durability,
			time_declaration,
		}))
	}

	pub(crate) fn parse_ringbuffer(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut capacity: Option<u64> = None;
		let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
		let mut settings = None;
		let mut durability = None;
		let mut time_declaration = AstTimeDeclaration::default();
		let mut eviction: Option<ParsedEviction> = None;

		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = {
				let current = self.current()?;
				match current.kind {
					TokenKind::Identifier => self.consume_identifier()?,
					TokenKind::Keyword(Keyword::Tag) => {
						let token = self.advance()?;
						Token {
							kind: TokenKind::Identifier,
							..token
						}
					}
					_ => {
						return Err(ValueError::from(TypeError::Ast {
							kind: AstErrorKind::UnexpectedToken {
								expected: RINGBUFFER_NON_IDENTIFIER_KEYS.to_string(),
							},
							message: format!(
								"expected {}, found `{}`",
								RINGBUFFER_NON_IDENTIFIER_KEYS,
								self.tokens.text(&current)
							),
							fragment: self.tokens.fragment(&current),
						}));
					}
				}
			};
			self.consume_operator(Operator::Colon)?;

			reject_repeated_key(&self.tokens, &mut seen, &key)?;
			match self.tokens.text(&key) {
				"capacity" => {
					let capacity_token = self.consume(TokenKind::Literal(Literal::Number))?;
					capacity = Some(self.tokens.text(&capacity_token).parse::<u64>().map_err(
						|_| {
							let fragment = self.tokens.fragment(&capacity_token);
							ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: "valid capacity number".to_string(),
								},
								message: format!(
									"Unexpected token: expected {}, got {}",
									"valid capacity number",
									fragment.text()
								),
								fragment,
							})
						},
					)?);
				}
				"partition" => {
					partition_by = self.parse_partition_config()?;
				}
				"row" => {
					settings = Some(self.parse_row_config()?);
				}
				"durability" => {
					durability = Some(self.parse_durability()?);
				}
				"time" => {
					time_declaration = self.parse_time_declaration()?;
				}
				"eviction" => {
					eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
				}
				_other => {
					let fragment = self.tokens.fragment(&key);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: RINGBUFFER_WITH_KEYS.to_string(),
						},
						message: format!(
							"Unexpected token: expected {}, got {}",
							RINGBUFFER_WITH_KEYS,
							fragment.text()
						),
						fragment,
					}));
				}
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

		let capacity = capacity.ok_or_else(|| {
			let fragment = self
				.current()
				.ok()
				.map(|t| self.tokens.fragment(&t))
				.unwrap_or_else(|| Fragment::internal("end of input"));
			ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "'capacity' is required for RINGBUFFER".to_string(),
				},
				message: format!(
					"Unexpected token: expected {}, got {}",
					"'capacity' is required for RINGBUFFER",
					fragment.text()
				),
				fragment,
			})
		})?;

		let ringbuffer = MaybeQualifiedRingBufferIdentifier::new(name).with_namespace(namespace);
		apply_ttl_eviction(&self.tokens, &mut settings, eviction)?;

		Ok(AstCreate::RingBuffer(AstCreateRingBuffer {
			token: self.tokens.fragment(&token),
			ringbuffer,
			columns,
			capacity,
			partition_by,
			settings,
			durability,
			time_declaration,
		}))
	}
}
