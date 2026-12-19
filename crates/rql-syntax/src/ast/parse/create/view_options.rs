// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::{
	ast::{
		ast::{
			AstStatement,
			create_object::{AstPartitionColumn, AstRowSettings, AstViewWithClause},
			create_view::{AstTimestampPrecision, AstViewStorageKind},
		},
		parse::{
			Parser,
			create::{
				EVICTION_REASONS, ParsedEviction, ViewStorageKindHint, apply_ttl_eviction,
				duplicate_eviction,
			},
		},
	},
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_view_as_clause(&mut self) -> Result<Option<AstStatement>, ValueError> {
		if self.consume_if(TokenKind::Operator(Operator::As))?.is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			let mut query_nodes = Vec::new();
			let mut has_pipes = false;

			loop {
				if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
					break;
				}

				let node = self.parse_node(Precedence::None)?;
				query_nodes.push(node);

				if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
				} else {
					self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				}
			}

			self.consume_operator(Operator::CloseCurly)?;

			Ok(Some(AstStatement {
				nodes: query_nodes,
				has_pipes,
				is_output: false,
				rql: Fragment::None,
			}))
		} else {
			Ok(None)
		}
	}

	pub(crate) fn parse_view_capacity(&mut self) -> Result<u64, ValueError> {
		let token = self.consume(TokenKind::Literal(Literal::Number))?;
		self.tokens.text(&token).parse::<u64>().map_err(|_| {
			let fragment = self.tokens.fragment(&token);
			ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "valid capacity number".to_string(),
				},
				message: format!("expected valid capacity number, got {}", fragment.text()),
				fragment,
			})
		})
	}

	pub(crate) fn parse_timestamp_precision(&mut self) -> Result<AstTimestampPrecision, ValueError> {
		let token = self.consume_identifier()?;
		Ok(match self.tokens.text(&token) {
			"second" => AstTimestampPrecision::Second,
			"millisecond" => AstTimestampPrecision::Millisecond,
			"microsecond" => AstTimestampPrecision::Microsecond,
			"nanosecond" => AstTimestampPrecision::Nanosecond,
			_ => {
				let fragment = self.tokens.fragment(&token);
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "second, millisecond, microsecond, or nanosecond".to_string(),
					},
					message: format!("unexpected precision '{}'", fragment.text()),
					fragment,
				}));
			}
		})
	}

	pub(crate) fn parse_view_storage_with_clause(
		&mut self,
		hint: ViewStorageKindHint,
	) -> Result<(AstViewStorageKind, Option<AstRowSettings>), ValueError> {
		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut settings = None;

		match hint {
			ViewStorageKindHint::Table => unreachable!(),
			ViewStorageKindHint::RingBuffer => {
				let mut capacity: Option<u64> = None;
				let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
				let mut eviction: Option<ParsedEviction> = None;

				loop {
					self.skip_new_line()?;
					if self.current()?.is_operator(Operator::CloseCurly) {
						break;
					}

					let key = self.consume_identifier()?;
					self.consume_operator(Operator::Colon)?;

					match self.tokens.text(&key) {
						"capacity" => {
							capacity = Some(self.parse_view_capacity()?);
						}
						"partition" => {
							partition_by = self.parse_partition_config()?;
						}
						"row" => {
							settings = Some(self.parse_row_config()?);
						}
						"eviction" => {
							if eviction.is_some() {
								return Err(duplicate_eviction(&self.tokens, &key));
							}
							eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
						}
						other => {
							let fragment = self.tokens.fragment(&key);
							return Err(ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: "'capacity', 'eviction', 'partition', or 'row'"
										.to_string(),
								},
								message: format!(
									"unexpected key '{}' in WITH clause",
									other
								),
								fragment,
							}));
						}
					}

					self.consume_if(TokenKind::Separator(Separator::Comma))?;
				}

				self.consume_operator(Operator::CloseCurly)?;

				let capacity = capacity.ok_or_else(|| {
					ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "capacity".to_string(),
						},
						message: "ringbuffer view requires 'capacity' in WITH clause"
							.to_string(),
						fragment: Fragment::internal(""),
					})
				})?;

				apply_ttl_eviction(&self.tokens, &mut settings, eviction)?;
				Ok((
					AstViewStorageKind::RingBuffer {
						capacity,
						partition_by,
					},
					settings,
				))
			}
			ViewStorageKindHint::Series => {
				let mut key_column: Option<String> = None;
				let mut precision: Option<AstTimestampPrecision> = None;
				let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
				let mut eviction: Option<ParsedEviction> = None;

				loop {
					self.skip_new_line()?;
					if self.current()?.is_operator(Operator::CloseCurly) {
						break;
					}

					let key = self.consume_identifier()?;
					self.consume_operator(Operator::Colon)?;

					match self.tokens.text(&key) {
						"key" => {
							let token = self.consume_identifier()?;
							key_column = Some(self.tokens.text(&token).to_string());
						}
						"precision" => {
							precision = Some(self.parse_timestamp_precision()?);
						}
						"partition" => {
							partition_by = self.parse_partition_config()?;
						}
						"row" => {
							settings = Some(self.parse_row_config()?);
						}
						"eviction" => {
							if eviction.is_some() {
								return Err(duplicate_eviction(&self.tokens, &key));
							}
							eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
						}
						other => {
							let fragment = self.tokens.fragment(&key);
							return Err(ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: "'key', 'precision', 'partition', 'row', or 'eviction'"
										.to_string(),
								},
								message: format!(
									"unexpected key '{}' in WITH clause",
									other
								),
								fragment,
							}));
						}
					}

					self.consume_if(TokenKind::Separator(Separator::Comma))?;
				}

				self.consume_operator(Operator::CloseCurly)?;

				apply_ttl_eviction(&self.tokens, &mut settings, eviction)?;
				let key_column = key_column.unwrap_or_default();
				Ok((
					AstViewStorageKind::Series {
						key_column,
						precision,
						partition_by,
					},
					settings,
				))
			}
		}
	}

	pub(crate) fn parse_view_with_clause(&mut self) -> Result<AstViewWithClause, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut clause = AstViewWithClause::default();
		let mut eviction = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match self.tokens.text(&key) {
				"partition" => {
					clause.partition_by = self.parse_partition_config()?;
				}
				"row" => {
					clause.settings = Some(self.parse_row_config()?);
				}
				"eviction" => {
					if eviction.is_some() {
						return Err(duplicate_eviction(&self.tokens, &key));
					}
					eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
				}
				other => {
					let fragment = self.tokens.fragment(&key);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "'eviction', 'partition', or 'row'".to_string(),
						},
						message: format!("unexpected key '{}' in WITH clause", other),
						fragment,
					}));
				}
			}

			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;
		apply_ttl_eviction(&self.tokens, &mut clause.settings, eviction)?;
		Ok(clause)
	}
}
