// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError, diagnostic::query::duplicate_field},
	fragment::Fragment,
	return_error,
};

use crate::{
	ast::{
		ast::{
			Ast,
			alter::AstAlter,
			create::AstCreate,
			drop::AstDrop,
			identity::{
				AstAlterAuthenticationMethod, AstAuthenticationMethodSetting, AstBodyEntry,
				AstCreateAuthentication, AstCreateAuthenticationMethod, AstDropAuthentication,
				AstDropAuthenticationMethod,
			},
			token::AstToken,
		},
		parse::Parser,
	},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

const METHOD: &str = "method";

struct MethodSettings {
	ttl: Option<Token<TokenKind>>,
	promote_guest: Option<Token<TokenKind>>,
	settings: Vec<AstAuthenticationMethodSetting>,
}

impl Parser {
	pub(crate) fn parse_create_authentication(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		self.consume_keyword(Keyword::For)?;
		let user_token = self.consume_identifier()?;
		let entries = self.parse_body_entries()?;

		Ok(AstCreate::Authentication(AstCreateAuthentication {
			token: self.tokens.fragment(&token),
			user: self.tokens.fragment(&user_token),
			entries,
		}))
	}

	pub(crate) fn parse_drop_authentication(&mut self, token: Token<TokenKind>) -> Result<AstDrop, ValueError> {
		let if_exists = self.parse_if_exists()?;
		self.consume_keyword(Keyword::For)?;
		let user_token = self.consume_identifier()?;
		let entries = self.parse_body_entries()?;

		let method = match entries.iter().find(|e| e.key.text() == METHOD).map(|e| &e.value) {
			Some(Ast::Identifier(method)) => method.token.clone(),
			Some(other) => {
				return Err(AstError::UnexpectedToken {
					expected: "the name of an authentication method".to_string(),
					fragment: other.token().clone(),
				}
				.into());
			}
			None => Fragment::None,
		};

		Ok(AstDrop::Authentication(AstDropAuthentication {
			token: self.tokens.fragment(&token),
			user: self.tokens.fragment(&user_token),
			if_exists,
			method,
		}))
	}

	pub(crate) fn consume_method_word(&mut self) -> Result<bool, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Identifier && self.tokens.text(&current).eq_ignore_ascii_case(METHOD) {
			self.advance()?;
			return Ok(true);
		}
		Ok(false)
	}

	pub(crate) fn expect_method_word(&mut self) -> Result<(), ValueError> {
		if self.consume_method_word()? {
			return Ok(());
		}
		let fragment = self.current().map(|t| self.tokens.fragment(&t))?;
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
		token: Token<TokenKind>,
	) -> Result<AstCreate, ValueError> {
		let name = self.consume_identifier()?;
		self.consume_keyword(Keyword::With)?;
		let settings = self.parse_authentication_method_settings()?;

		let Some(ttl) = settings.ttl else {
			let fragment = self.tokens.fragment(&name);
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
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name),
			ttl: AstToken {
				kind: ttl.kind,
				fragment: self.tokens.fragment(&ttl),
			},
			promote_guest: settings.promote_guest.map(|t| AstToken {
				kind: t.kind,
				fragment: self.tokens.fragment(&t),
			}),
			settings: settings.settings,
		}))
	}

	pub(crate) fn parse_alter_authentication_method(
		&mut self,
		token: Token<TokenKind>,
	) -> Result<AstAlter, ValueError> {
		let name = self.consume_identifier()?;
		self.consume_keyword(Keyword::With)?;
		let settings = self.parse_authentication_method_settings()?;

		Ok(AstAlter::AuthenticationMethod(AstAlterAuthenticationMethod {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name),
			ttl: settings.ttl.map(|t| AstToken {
				kind: t.kind,
				fragment: self.tokens.fragment(&t),
			}),
			promote_guest: settings.promote_guest.map(|t| AstToken {
				kind: t.kind,
				fragment: self.tokens.fragment(&t),
			}),
			settings: settings.settings,
		}))
	}

	pub(crate) fn parse_drop_authentication_method(
		&mut self,
		token: Token<TokenKind>,
	) -> Result<AstDrop, ValueError> {
		let if_exists = self.parse_if_exists()?;
		let name = self.consume_identifier()?;

		Ok(AstDrop::AuthenticationMethod(AstDropAuthenticationMethod {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name),
			if_exists,
		}))
	}

	fn parse_authentication_method_settings(&mut self) -> Result<MethodSettings, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut seen: Vec<Token<TokenKind>> = Vec::new();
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
			if seen.iter().any(|earlier| self.tokens.text(&earlier) == self.tokens.text(&key)) {
				return_error!(duplicate_field(self.tokens.fragment(&key), self.tokens.text(&key)));
			}
			self.consume_operator(Operator::Colon)?;

			match self.tokens.text(&key) {
				"ttl" => parsed.ttl = Some(self.consume_duration_or_forever()?),
				"promote_guest" => parsed.promote_guest = Some(self.consume_boolean("promote_guest")?),
				_ => {
					let value = self.consume_setting_text(&key)?;
					parsed.settings.push(AstAuthenticationMethodSetting {
						key: self.tokens.fragment(&key),
						value: self.tokens.fragment(&value),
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

	fn consume_setting_text(&mut self, key: &Token<TokenKind>) -> Result<Token<TokenKind>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Literal(Literal::Text) {
			return self.advance();
		}
		let fragment = self.tokens.fragment(&current);
		Err(ValueError::from(TypeError::Ast {
			kind: AstErrorKind::UnexpectedToken {
				expected: "a string literal".to_string(),
			},
			message: format!(
				"expected string literal for '{}', found `{}`",
				self.tokens.text(&key),
				fragment.text()
			),
			fragment,
		}))
	}

	pub(crate) fn parse_body_entries(&mut self) -> Result<Vec<AstBodyEntry>, ValueError> {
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
				key: self.tokens.fragment(&key_token),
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
