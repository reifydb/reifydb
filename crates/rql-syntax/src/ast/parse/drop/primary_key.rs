// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::drop::{AstDrop, AstDropPrimaryKey},
		identifier::MaybeQualifiedTableIdentifier,
		parse::Parser,
	},
	token::{
		keyword::Keyword,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_drop_primary_key(&mut self, token: Token<TokenKind>) -> Result<AstDrop, ValueError> {
		self.consume_keyword(Keyword::Key)?;
		let if_exists = self.parse_if_exists()?;
		self.consume_keyword(Keyword::On)?;
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		Ok(AstDrop::PrimaryKey(AstDropPrimaryKey {
			token: self.tokens.fragment(&token),
			if_exists,
			table: MaybeQualifiedTableIdentifier::new(name).with_namespace(namespace),
		}))
	}
}
