// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::identity::{AstGrant, AstRevoke},
		parse::Parser,
	},
	token::keyword::Keyword,
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_grant(&mut self) -> Result<AstGrant<'bump>, ValueError> {
		let token = self.consume_keyword(Keyword::Grant)?;
		let role_token = self.consume_identifier()?;
		self.consume_keyword(Keyword::To)?;
		let user_token = self.consume_identifier()?;

		Ok(AstGrant {
			token,
			role: role_token.fragment,
			user: user_token.fragment,
		})
	}

	pub(crate) fn parse_revoke(&mut self) -> Result<AstRevoke<'bump>, ValueError> {
		let token = self.consume_keyword(Keyword::Revoke)?;
		let role_token = self.consume_identifier()?;
		self.consume_keyword(Keyword::From)?;
		let user_token = self.consume_identifier()?;

		Ok(AstRevoke {
			token,
			role: role_token.fragment,
			user: user_token.fragment,
		})
	}
}

#[cfg(test)]
mod tests;
