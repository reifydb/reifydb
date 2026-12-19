// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstGate, parse::Parser},
	token::keyword::Keyword,
};

impl Parser {
	pub(crate) fn parse_gate(&mut self) -> Result<AstGate, ValueError> {
		let (token, node, rql) = self.parse_keyword_with_optional_braces_single(Keyword::Gate)?;
		Ok(AstGate {
			token: self.tokens.fragment(&token),
			node,
			rql,
		})
	}
}
