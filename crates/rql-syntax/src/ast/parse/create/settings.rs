// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::{
	ast::{
		ast::{
			create_object::{
				AstColumnSettings, AstEvictionVisibility, AstPersistent, AstRowSettings,
				AstSeriesEncoding, AstTtl,
			},
			token::AstToken,
		},
		parse::{
			Parser,
			create::{
				EVICTION_VALUES, ParsedEviction, ROW_CONFIG_KEYS, duplicate_eviction_reason,
				unexpected_option,
			},
		},
	},
	token::{
		keyword::FOREVER,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_column_config(&mut self) -> Result<AstColumnSettings, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;
		let mut settings = AstColumnSettings::default();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match self.tokens.text(&key) {
				"encoding" => {
					if settings.encoding.is_some() {
						return Err(unexpected_option(
							&self.tokens,
							&key,
							"'encoding' given once",
						));
					}
					settings.encoding = Some(self.parse_encoding_config()?);
				}
				_other => return Err(unexpected_option(&self.tokens, &key, "'encoding'")),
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
		Ok(settings)
	}

	fn parse_encoding_config(&mut self) -> Result<AstSeriesEncoding, ValueError> {
		let open = self.consume_operator(Operator::OpenCurly)?;
		self.skip_new_line()?;
		if self.current()?.is_operator(Operator::CloseCurly) {
			return Err(unexpected_option(&self.tokens, &open, "exactly one encoding name"));
		}
		let name = self.consume_identifier()?;
		self.consume_operator(Operator::Colon)?;
		self.consume_operator(Operator::OpenCurly)?;
		let mut params: Vec<(Fragment, Fragment)> = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			if params.iter().any(|(existing, _)| existing.text() == self.tokens.text(&key)) {
				return Err(unexpected_option(&self.tokens, &key, "unique encoding parameter names"));
			}
			self.consume_operator(Operator::Colon)?;
			let value = self.consume_identifier()?;
			params.push((self.tokens.fragment(&key), self.tokens.fragment(&value)));

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}
		self.consume_operator(Operator::CloseCurly)?;
		self.skip_new_line()?;
		let current = self.current()?;
		if !current.is_operator(Operator::CloseCurly) {
			return Err(unexpected_option(&self.tokens, &current, "exactly one encoding name"));
		}
		self.consume_operator(Operator::CloseCurly)?;
		Ok(AstSeriesEncoding {
			name: self.tokens.fragment(&name),
			params,
		})
	}

	pub(crate) fn parse_eviction_config(&mut self, reasons: &str) -> Result<ParsedEviction, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut ttl: Option<(Token<TokenKind>, AstEvictionVisibility)> = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let reason = self.consume_queue_option_key(reasons)?;
			self.consume_operator(Operator::Colon)?;

			match self.tokens.text(&reason) {
				"ttl" => {
					if ttl.is_some() {
						return Err(duplicate_eviction_reason(&self.tokens, &reason));
					}
					let value = self.parse_eviction_visibility()?;
					ttl = Some((reason, value));
				}
				_ => return Err(unexpected_option(&self.tokens, &reason, reasons)),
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

		Ok(ParsedEviction {
			ttl,
		})
	}

	fn parse_eviction_visibility(&mut self) -> Result<AstEvictionVisibility, ValueError> {
		let value = self.consume_queue_option_key(EVICTION_VALUES)?;
		match self.tokens.text(&value) {
			"visible" => Ok(AstEvictionVisibility::Visible),
			"silent" => Ok(AstEvictionVisibility::Silent),
			_ => Err(unexpected_option(&self.tokens, &value, EVICTION_VALUES)),
		}
	}

	pub(crate) fn parse_row_config(&mut self) -> Result<AstRowSettings, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut duration: Option<Token<TokenKind>> = None;
		let mut anchor: Option<Token<TokenKind>> = None;
		let mut persistent: Option<AstPersistent> = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match self.tokens.text(&key) {
				"ttl" => {
					duration = Some(self.consume_duration(ROW_CONFIG_KEYS)?);
				}
				"on" => {
					anchor = Some(self.consume_identifier()?);
				}
				"persistent" => {
					let token = self.consume_boolean("persistent")?;
					persistent = Some(AstPersistent {
						value: token.kind == TokenKind::Literal(Literal::True),
						token: self.tokens.fragment(&token),
					});
				}
				_other => {
					let fragment = self.tokens.fragment(&key);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: ROW_CONFIG_KEYS.to_string(),
						},
						message: format!(
							"expected {} in row config, found `{}`",
							ROW_CONFIG_KEYS,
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

		if duration.is_none() && persistent.is_none() {
			let fragment = self
				.current()
				.ok()
				.map(|t| self.tokens.fragment(&t))
				.unwrap_or_else(|| Fragment::internal("end of input"));
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "'ttl' is required in row config".to_string(),
				},
				message: "'ttl' is required in row config".to_string(),
				fragment,
			}));
		}

		if duration.is_none()
			&& let Some(orphan) = anchor
		{
			let fragment = self.tokens.fragment(&orphan);
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "a 'ttl' alongside it".to_string(),
				},
				message: "'on' qualifies a 'ttl'; add 'ttl' to the row config".to_string(),
				fragment,
			}));
		}

		if let Some(p) = &persistent
			&& !p.value && duration.is_none()
		{
			let fragment = p.token.clone();
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "a 'ttl' alongside 'persistent: false'".to_string(),
				},
				message: "a non-persistent object requires a row ttl; add 'ttl' to the row config"
					.to_string(),
				fragment,
			}));
		}

		Ok(AstRowSettings {
			ttl: duration.map(|duration| AstTtl {
				duration: AstToken {
					kind: duration.kind,
					fragment: self.tokens.fragment(&duration),
				},
				anchor: anchor.map(|t| self.tokens.fragment(&t)),
			}),
			persistent,
			ttl_eviction: AstEvictionVisibility::Silent,
		})
	}

	pub(crate) fn consume_duration(&mut self, context: &str) -> Result<Token<TokenKind>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Literal(Literal::Duration) {
			return self.advance();
		}
		let fragment = self.tokens.fragment(&current);
		Err(ValueError::from(TypeError::Ast {
			kind: AstErrorKind::UnexpectedToken {
				expected: "duration literal".to_string(),
			},
			message: format!(
				"expected a bare duration literal such as `2h` for {}, found `{}`",
				context,
				fragment.text()
			),
			fragment,
		}))
	}

	pub(crate) fn consume_duration_or_forever(&mut self) -> Result<Token<TokenKind>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Identifier && self.tokens.text(&current) == FOREVER {
			return self.advance();
		}
		self.consume_duration("'ttl', or the keyword `forever`,")
	}

	pub(crate) fn consume_boolean(&mut self, key: &str) -> Result<Token<TokenKind>, ValueError> {
		let current = self.current()?;
		match current.kind {
			TokenKind::Literal(Literal::True) | TokenKind::Literal(Literal::False) => self.advance(),
			_ => {
				let fragment = self.tokens.fragment(&current);
				Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "'true' or 'false'".to_string(),
					},
					message: format!(
						"expected boolean literal for '{}', found `{}`",
						key,
						fragment.text()
					),
					fragment,
				}))
			}
		}
	}
}
