// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::error::diagnostic::query::duplicate_field;
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	return_error,
};

use crate::{
	ast::{
		ast::{
			alter::AstAlter,
			create::AstCreate,
			drop::AstDrop,
			identity::{
				AstAlterAuthenticationMethod, AstAuthenticationMethodSetting, AstBodyEntry,
				AstCreateAuthentication, AstCreateAuthenticationMethod, AstDropAuthentication,
				AstDropAuthenticationMethod,
			},
		},
		parse::{Parser, Precedence},
	},
	bump::BumpFragment,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

const METHOD: &str = "method";

struct MethodSettings<'bump> {
	ttl: Option<Token<'bump>>,
	promote_guest: Option<Token<'bump>>,
	settings: Vec<AstAuthenticationMethodSetting<'bump>>,
}

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_create_authentication(
		&mut self,
		token: Token<'bump>,
	) -> Result<AstCreate<'bump>, ValueError> {
		self.consume_keyword(Keyword::For)?;
		let user_token = self.consume_identifier()?;
		let entries = self.parse_body_entries()?;

		Ok(AstCreate::Authentication(AstCreateAuthentication {
			token,
			user: user_token.fragment,
			entries,
		}))
	}

	pub(crate) fn parse_drop_authentication(&mut self, token: Token<'bump>) -> Result<AstDrop<'bump>, ValueError> {
		let if_exists = self.parse_if_exists()?;
		self.consume_keyword(Keyword::For)?;
		let user_token = self.consume_identifier()?;
		let entries = self.parse_body_entries()?;

		let method = entries
			.iter()
			.find(|e| e.key.text() == "method")
			.map(|e| e.value.as_identifier().token.fragment)
			.unwrap_or(BumpFragment::None);

		Ok(AstDrop::Authentication(AstDropAuthentication {
			token,
			user: user_token.fragment,
			if_exists,
			method,
		}))
	}

	pub(crate) fn consume_method_word(&mut self) -> Result<bool, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Identifier && current.fragment.text().eq_ignore_ascii_case(METHOD) {
			self.advance()?;
			return Ok(true);
		}
		Ok(false)
	}

	pub(crate) fn expect_method_word(&mut self) -> Result<(), ValueError> {
		if self.consume_method_word()? {
			return Ok(());
		}
		let fragment = self.current()?.fragment.to_owned();
		Err(ValueError::from(TypeError::Ast {
			kind: AstErrorKind::UnexpectedToken {
				expected: "'method'".to_string(),
			},
			message: format!("expected `METHOD` after `ALTER AUTHENTICATION`, found `{}`", fragment.text()),
			fragment,
		}))
	}

	pub(crate) fn parse_create_authentication_method(
		&mut self,
		token: Token<'bump>,
	) -> Result<AstCreate<'bump>, ValueError> {
		let name = self.consume_identifier()?;
		self.consume_keyword(Keyword::With)?;
		let settings = self.parse_authentication_method_settings()?;

		let Some(ttl) = settings.ttl else {
			let fragment = name.fragment.to_owned();
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "'ttl' is required for an authentication method".to_string(),
				},
				message: format!(
					"'ttl' is required for authentication method `{}` (use a duration or `forever`)",
					fragment.text()
				),
				fragment,
			}));
		};

		Ok(AstCreate::AuthenticationMethod(AstCreateAuthenticationMethod {
			token,
			name: name.fragment,
			ttl,
			promote_guest: settings.promote_guest,
			settings: settings.settings,
		}))
	}

	pub(crate) fn parse_alter_authentication_method(
		&mut self,
		token: Token<'bump>,
	) -> Result<AstAlter<'bump>, ValueError> {
		let name = self.consume_identifier()?;
		self.consume_keyword(Keyword::With)?;
		let settings = self.parse_authentication_method_settings()?;

		Ok(AstAlter::AuthenticationMethod(AstAlterAuthenticationMethod {
			token,
			name: name.fragment,
			ttl: settings.ttl,
			promote_guest: settings.promote_guest,
			settings: settings.settings,
		}))
	}

	pub(crate) fn parse_drop_authentication_method(
		&mut self,
		token: Token<'bump>,
	) -> Result<AstDrop<'bump>, ValueError> {
		let if_exists = self.parse_if_exists()?;
		let name = self.consume_identifier()?;

		Ok(AstDrop::AuthenticationMethod(AstDropAuthenticationMethod {
			token,
			name: name.fragment,
			if_exists,
		}))
	}

	fn parse_authentication_method_settings(&mut self) -> Result<MethodSettings<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut seen: Vec<Token<'bump>> = Vec::new();
		let mut parsed = MethodSettings {
			ttl: None,
			promote_guest: None,
			settings: Vec::new(),
		};

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			if seen.iter().any(|earlier| earlier.fragment.text() == key.fragment.text()) {
				return_error!(duplicate_field(key.fragment.to_owned(), key.fragment.text()));
			}
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"ttl" => parsed.ttl = Some(self.consume_duration_or_forever()?),
				"promote_guest" => parsed.promote_guest = Some(self.consume_boolean("promote_guest")?),
				_ => {
					let value = self.consume_setting_text(&key)?;
					parsed.settings.push(AstAuthenticationMethodSetting {
						key: key.fragment,
						value: value.fragment,
					});
				}
			}
			seen.push(key);

			self.skip_new_line()?;
			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;
		Ok(parsed)
	}

	fn consume_setting_text(&mut self, key: &Token<'bump>) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Literal(Literal::Text) {
			return self.advance();
		}
		let fragment = current.fragment.to_owned();
		Err(ValueError::from(TypeError::Ast {
			kind: AstErrorKind::UnexpectedToken {
				expected: "a string literal".to_string(),
			},
			message: format!(
				"expected string literal for '{}', found `{}`",
				key.fragment.text(),
				fragment.text()
			),
			fragment,
		}))
	}

	pub(crate) fn parse_body_entries(&mut self) -> Result<Vec<AstBodyEntry<'bump>>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;
		self.skip_new_line()?;

		let mut entries = Vec::new();
		loop {
			if self.is_eof() {
				break;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key_token = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;
			let value = self.parse_node(Precedence::None)?;

			entries.push(AstBodyEntry {
				key: key_token.fragment,
				value,
			});

			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
			self.skip_new_line()?;
		}

		self.consume_operator(Operator::CloseCurly)?;
		Ok(entries)
	}
}

#[cfg(test)]
mod tests;
