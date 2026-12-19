// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::{AstCreateNamespace, AstCreateRemoteNamespace},
		},
		identifier::MaybeQualifiedNamespaceIdentifier,
		parse::Parser,
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_namespace(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut if_not_exists = if (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			true
		} else {
			false
		};

		let segments = self.parse_double_colon_separated_identifiers()?;

		if !if_not_exists && (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			if_not_exists = true;
		}

		let namespace = MaybeQualifiedNamespaceIdentifier::new(
			segments.into_iter().map(|s| s.into_fragment()).collect(),
		);
		Ok(AstCreate::Namespace(AstCreateNamespace {
			token,
			namespace,
			if_not_exists,
		}))
	}

	pub(crate) fn parse_remote_namespace(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut if_not_exists = if (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			true
		} else {
			false
		};

		let segments = self.parse_double_colon_separated_identifiers()?;

		if !if_not_exists && (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			if_not_exists = true;
		}

		let namespace = MaybeQualifiedNamespaceIdentifier::new(
			segments.into_iter().map(|s| s.into_fragment()).collect(),
		);

		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut grpc = None;
		let mut remote_token = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"grpc" => {
					let value = self.consume_literal(Literal::Text)?;
					grpc = Some(value.fragment);
				}
				"token" => {
					let value = self.consume_literal(Literal::Text)?;
					remote_token = Some(value.fragment);
				}
				_other => {
					let fragment = key.fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "'grpc' or 'token'".to_string(),
						},
						message: format!(
							"Unexpected token: expected {}, got {}",
							"'grpc' or 'token'",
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

		let grpc = grpc.ok_or_else(|| {
			ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "'grpc' key in WITH block".to_string(),
				},
				message: "CREATE REMOTE NAMESPACE requires 'grpc' in WITH block".to_string(),
				fragment: token.fragment.to_owned(),
			})
		})?;

		Ok(AstCreate::RemoteNamespace(AstCreateRemoteNamespace {
			token,
			namespace,
			if_not_exists,
			grpc,
			token_value: remote_token,
		}))
	}
}
