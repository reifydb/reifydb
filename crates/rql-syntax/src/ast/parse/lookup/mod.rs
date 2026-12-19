// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::query::{AstJoinType, AstLookup},
		parse::Parser,
	},
	token::{keyword::Keyword, operator::Operator},
};

impl Parser {
	pub(crate) fn parse_lookup(&mut self, join_type: AstJoinType) -> Result<AstLookup, ValueError> {
		let start = self.current()?;
		let token = match join_type {
			AstJoinType::Inner => self.consume_keyword(Keyword::Inner)?,
			AstJoinType::Left => self.consume_keyword(Keyword::Left)?,
		};
		self.consume_keyword(Keyword::Lookup)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstLookup {
			token: self.tokens.fragment(&token),
			join_type,
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(&start),
		})
	}
}

#[cfg(test)]
pub mod tests;
