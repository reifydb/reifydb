// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, value::identity::IdentityKind};

use crate::{
	ast::{
		ast::{
			alter::AstAlter,
			create::AstCreate,
			drop::AstDrop,
			identity::{
				AstAlterIdentity, AstCreateIdentity, AstCreateIdentityAttribute, AstCreateRole,
				AstDropIdentity, AstDropIdentityAttribute, AstDropRole,
			},
		},
		parse::Parser,
	},
	token::{
		operator::Operator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_create_identity(
		&mut self,
		token: Token<TokenKind>,
		kind: IdentityKind,
	) -> Result<AstCreate, ValueError> {
		let name_token = self.consume_identifier()?;

		let entries = if !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly) {
			self.parse_body_entries()?
		} else {
			Vec::new()
		};

		Ok(AstCreate::Identity(AstCreateIdentity {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name_token),
			kind,
			entries,
		}))
	}

	pub(crate) fn parse_alter_identity(&mut self, token: Token<TokenKind>) -> Result<AstAlter, ValueError> {
		let name_token = self.consume_identifier()?;
		let entries = self.parse_body_entries()?;

		Ok(AstAlter::Identity(AstAlterIdentity {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name_token),
			entries,
		}))
	}

	pub(crate) fn parse_create_identity_attribute(
		&mut self,
		token: Token<TokenKind>,
	) -> Result<AstCreate, ValueError> {
		let name_token = self.consume_identifier()?;
		self.consume_operator(Operator::Colon)?;
		let value_type = self.parse_type()?;

		Ok(AstCreate::IdentityAttribute(AstCreateIdentityAttribute {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name_token),
			value_type,
		}))
	}

	pub(crate) fn parse_create_role(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let name_token = self.consume_identifier()?;

		Ok(AstCreate::Role(AstCreateRole {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name_token),
		}))
	}

	pub(crate) fn parse_drop_identity(
		&mut self,
		token: Token<TokenKind>,
		kind: IdentityKind,
	) -> Result<AstDrop, ValueError> {
		let if_exists = self.parse_if_exists()?;
		let name_token = self.consume_identifier()?;

		Ok(AstDrop::Identity(AstDropIdentity {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name_token),
			kind,
			if_exists,
		}))
	}

	pub(crate) fn parse_drop_identity_attribute(&mut self, token: Token<TokenKind>) -> Result<AstDrop, ValueError> {
		let if_exists = self.parse_if_exists()?;
		let name_token = self.consume_identifier()?;

		Ok(AstDrop::IdentityAttribute(AstDropIdentityAttribute {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name_token),
			if_exists,
		}))
	}

	pub(crate) fn parse_drop_role(&mut self, token: Token<TokenKind>) -> Result<AstDrop, ValueError> {
		let if_exists = self.parse_if_exists()?;
		let name_token = self.consume_identifier()?;

		Ok(AstDrop::Role(AstDropRole {
			token: self.tokens.fragment(&token),
			name: self.tokens.fragment(&name_token),
			if_exists,
		}))
	}
}

#[cfg(test)]
mod tests;
