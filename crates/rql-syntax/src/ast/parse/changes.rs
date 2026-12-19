// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstChanges, parse::Parser},
	token::keyword::Keyword,
};

impl Parser {
	pub(crate) fn parse_changes(&mut self) -> Result<AstChanges, ValueError> {
		let token = self.consume_keyword(Keyword::Changes)?;
		let with = self.parse_operator_with()?;
		Ok(AstChanges {
			token: self.tokens.fragment(&token),
			with,
		})
	}
}
