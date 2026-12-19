// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstExtend, parse::Parser},
	diagnostic::OperationKind,
	token::keyword::Keyword,
};

impl Parser {
	pub(crate) fn parse_extend(&mut self) -> Result<AstExtend, ValueError> {
		let (token, nodes, rql) =
			self.parse_keyword_with_braced_expressions(Keyword::Extend, OperationKind::Extend)?;
		Ok(AstExtend {
			token: self.tokens.fragment(&token),
			nodes,
			rql,
		})
	}
}

#[cfg(test)]
pub mod tests;
