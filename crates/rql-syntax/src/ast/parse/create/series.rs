// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::{AstCreateSeries, AstPartitionColumn, AstTimeDeclaration},
			create_view::AstTimestampPrecision,
		},
		identifier::{MaybeQualifiedSeriesIdentifier, MaybeQualifiedSumTypeIdentifier},
		parse::{
			Parser,
			create::{
				EVICTION_REASONS, SERIES_WITH_KEYS, apply_ttl_eviction, reject_repeated_key,
				unexpected_option,
			},
		},
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_series(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let series = MaybeQualifiedSeriesIdentifier::new(name).with_namespace(namespace);

		let mut tag = None;
		let mut key_field = None;
		let mut precision = None;
		let mut settings = None;
		let mut durability = None;
		let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
		let mut time_declaration = AstTimeDeclaration::default();
		let mut column = None;
		let mut eviction = None;

		if self.consume_if(TokenKind::Keyword(Keyword::With))?.is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			let mut seen = Vec::new();
			loop {
				self.skip_new_line()?;

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}

				let with_key = {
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
									expected: SERIES_WITH_KEYS.to_string(),
								},
								message: format!(
									"expected {}, found `{}`",
									SERIES_WITH_KEYS,
									self.tokens.text(&current)
								),
								fragment: self.tokens.fragment(&current),
							}));
						}
					}
				};
				self.consume_operator(Operator::Colon)?;

				if !matches!(self.tokens.text(&with_key), "column") {
					reject_repeated_key(&self.tokens, &mut seen, &with_key)?;
				}
				match self.tokens.text(&with_key) {
					"key" => {
						let key_token = self.consume_identifier()?;
						key_field = Some(self.tokens.fragment(&key_token));
					}
					"tag" => {
						let mut tag_segments =
							self.parse_double_colon_separated_identifiers()?;
						let tag_name = tag_segments.pop().unwrap().into_fragment();
						let tag_namespace: Vec<_> =
							tag_segments.into_iter().map(|s| s.into_fragment()).collect();
						tag = Some(MaybeQualifiedSumTypeIdentifier::new(tag_name)
							.with_namespace(tag_namespace));
					}
					"precision" => {
						let prec_token = self.consume_identifier()?;
						precision = Some(match self.tokens.text(&prec_token) {
							"second" => AstTimestampPrecision::Second,
							"millisecond" => AstTimestampPrecision::Millisecond,
							"microsecond" => AstTimestampPrecision::Microsecond,
							"nanosecond" => AstTimestampPrecision::Nanosecond,
							_ => {
								let fragment = self.tokens.fragment(&prec_token);
								return Err(ValueError::from(TypeError::Ast {
									kind: AstErrorKind::UnexpectedToken {
										expected: "'second', 'millisecond', 'microsecond', or 'nanosecond'"
											.to_string(),
									},
									message: format!(
										"Unexpected token: expected {}, got {}",
										"'second', 'millisecond', 'microsecond', or 'nanosecond'",
										fragment.text()
									),
									fragment,
								}));
							}
						});
					}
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
					"column" => {
						if column.is_some() {
							return Err(unexpected_option(
								&self.tokens,
								&with_key,
								"'column' given once",
							));
						}
						column = Some(self.parse_column_config()?);
					}
					_other => {
						let fragment = self.tokens.fragment(&with_key);
						return Err(ValueError::from(TypeError::Ast {
							kind: AstErrorKind::UnexpectedToken {
								expected: SERIES_WITH_KEYS.to_string(),
							},
							message: format!(
								"Unexpected token: expected {}, got {}",
								SERIES_WITH_KEYS,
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

		let key_fragment = match key_field {
			Some(k) => Some(k),
			None => {
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "WITH block containing 'key' field".to_string(),
					},
					message: "CREATE SERIES requires a WITH block with a 'key' field specifying the ordering column".to_string(),
					fragment: self.tokens.fragment(&token),
				}));
			}
		};

		Ok(AstCreate::Series(AstCreateSeries {
			token: self.tokens.fragment(&token),
			series,
			columns,
			tag,
			key: key_fragment,
			precision,
			partition_by,
			settings,
			durability,
			time_declaration,
			column,
		}))
	}
}
