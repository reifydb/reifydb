// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::ringbuffer::EvictionVisibility;
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::{
	ast::{
		ast::create_object::{AstColumnSettings, AstPersistent, AstRowSettings, AstSeriesEncoding, AstTtl},
		parse::{
			Parser,
			create::{
				EVICTION_VALUES, ParsedEviction, ROW_CONFIG_KEYS, duplicate_eviction_reason,
				unexpected_option,
			},
		},
	},
	bump::BumpFragment,
	token::{
		keyword::FOREVER,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_column_config(&mut self) -> Result<AstColumnSettings<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;
		let mut settings = AstColumnSettings::default();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"encoding" => {
					if settings.encoding.is_some() {
						return Err(unexpected_option(&key, "'encoding' given once"));
					}
					settings.encoding = Some(self.parse_encoding_config()?);
				}
				_other => return Err(unexpected_option(&key, "'encoding'")),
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

	fn parse_encoding_config(&mut self) -> Result<AstSeriesEncoding<'bump>, ValueError> {
		let open = self.consume_operator(Operator::OpenCurly)?;
		self.skip_new_line()?;
		if self.current()?.is_operator(Operator::CloseCurly) {
			return Err(unexpected_option(&open, "exactly one encoding name"));
		}
		let name = self.consume_identifier()?;
		self.consume_operator(Operator::Colon)?;
		self.consume_operator(Operator::OpenCurly)?;
		let mut params: Vec<(BumpFragment<'bump>, BumpFragment<'bump>)> = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			if params.iter().any(|(existing, _)| existing.text() == key.fragment.text()) {
				return Err(unexpected_option(&key, "unique encoding parameter names"));
			}
			self.consume_operator(Operator::Colon)?;
			let value = self.consume_identifier()?;
			params.push((key.fragment, value.fragment));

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
			return Err(unexpected_option(&current, "exactly one encoding name"));
		}
		self.consume_operator(Operator::CloseCurly)?;
		Ok(AstSeriesEncoding {
			name: name.fragment,
			params,
		})
	}

	pub(crate) fn parse_eviction_config(&mut self, reasons: &str) -> Result<ParsedEviction<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut ttl: Option<(Token<'bump>, EvictionVisibility)> = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let reason = self.consume_queue_option_key(reasons)?;
			self.consume_operator(Operator::Colon)?;

			match reason.fragment.text() {
				"ttl" => {
					if ttl.is_some() {
						return Err(duplicate_eviction_reason(&reason));
					}
					let value = self.parse_eviction_visibility()?;
					ttl = Some((reason, value));
				}
				_ => return Err(unexpected_option(&reason, reasons)),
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

	fn parse_eviction_visibility(&mut self) -> Result<EvictionVisibility, ValueError> {
		let value = self.consume_queue_option_key(EVICTION_VALUES)?;
		match value.fragment.text() {
			"visible" => Ok(EvictionVisibility::Visible),
			"silent" => Ok(EvictionVisibility::Silent),
			_ => Err(unexpected_option(&value, EVICTION_VALUES)),
		}
	}

	pub(crate) fn parse_row_config(&mut self) -> Result<AstRowSettings<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut duration: Option<Token<'bump>> = None;
		let mut anchor: Option<Token<'bump>> = None;
		let mut persistent: Option<AstPersistent<'bump>> = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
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
						token,
					});
				}
				_other => {
					let fragment = key.fragment.to_owned();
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
				.map(|t| t.fragment.to_owned())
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
			let fragment = orphan.fragment.to_owned();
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
			let fragment = p.token.fragment.to_owned();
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
				duration,
				anchor,
			}),
			persistent,
			ttl_eviction: EvictionVisibility::Silent,
		})
	}

	pub(crate) fn consume_duration(&mut self, context: &str) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Literal(Literal::Duration) {
			return self.advance();
		}
		let fragment = current.fragment.to_owned();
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

	pub(crate) fn consume_duration_or_forever(&mut self) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Identifier && current.fragment.text() == FOREVER {
			return self.advance();
		}
		self.consume_duration("'ttl', or the keyword `forever`,")
	}

	pub(crate) fn consume_boolean(&mut self, key: &str) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		match current.kind {
			TokenKind::Literal(Literal::True) | TokenKind::Literal(Literal::False) => self.advance(),
			_ => {
				let fragment = current.fragment.to_owned();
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
