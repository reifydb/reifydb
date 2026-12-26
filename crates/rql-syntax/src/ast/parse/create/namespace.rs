// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::{AstCreateNamespace, AstCreateRemoteNamespace},
		},
		identifier::{MaybeQualifiedNamespaceIdentifier, UnqualifiedIdentifier},
		parse::{Parser, create::reject_repeated_key, parse_depth::ParseDepth},
	},
	diagnostic::AstError,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_namespace(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut if_not_exists = if (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			true
		} else {
			false
		};

		let segments = self.parse_namespace_path()?;

		if !if_not_exists && (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			if_not_exists = true;
		}

		let namespace = MaybeQualifiedNamespaceIdentifier::new(
			segments.into_iter().map(|s| s.into_fragment()).collect(),
		);
		Ok(AstCreate::Namespace(AstCreateNamespace {
			token: self.tokens.fragment(&token),
			namespace,
			if_not_exists,
		}))
	}

	fn parse_namespace_path(&mut self) -> Result<Vec<UnqualifiedIdentifier>, ValueError> {
		let segments = self.parse_double_colon_separated_identifiers()?;
		match segments.get(ParseDepth::MAX.depth()) {
			Some(segment) => Err(AstError::MaxDepthExceeded {
				fragment: segment.clone().into_fragment(),
			}
			.into()),
			None => Ok(segments),
		}
	}

	pub(crate) fn parse_remote_namespace(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut if_not_exists = if (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			true
		} else {
			false
		};

		let segments = self.parse_namespace_path()?;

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
				"grpc" => {
					let value = self.consume_literal(Literal::Text)?;
					grpc = Some(self.tokens.fragment(&value));
				}
				"token" => {
					let value = self.consume_literal(Literal::Text)?;
					remote_token = Some(self.tokens.fragment(&value));
				}
				_other => {
					let fragment = self.tokens.fragment(&key);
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
				fragment: self.tokens.fragment(&token),
			})
		})?;

		Ok(AstCreate::RemoteNamespace(AstCreateRemoteNamespace {
			token: self.tokens.fragment(&token),
			namespace,
			if_not_exists,
			grpc,
			token_value: remote_token,
		}))
	}
}
