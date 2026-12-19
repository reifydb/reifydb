// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::query::AstMap,
		parse::{Parser, reject_duplicate_aliases},
	},
	diagnostic::OperationKind,
	token::keyword::Keyword,
};

impl Parser {
	pub(crate) fn parse_map(&mut self) -> Result<AstMap, ValueError> {
		let (token, nodes, rql) =
			self.parse_keyword_with_braced_expressions(Keyword::Map, OperationKind::Map)?;
		reject_duplicate_aliases(&nodes)?;
		Ok(AstMap {
			token: self.tokens.fragment(&token),
			nodes,
			rql,
		})
	}
}

#[cfg(test)]
pub mod tests;
