// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::common::JoinType;
use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstLookup, parse::Parser},
	token::{keyword::Keyword, operator::Operator},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_lookup(&mut self, join_type: JoinType) -> Result<AstLookup<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = match join_type {
			JoinType::Inner => self.consume_keyword(Keyword::Inner)?,
			JoinType::Left => self.consume_keyword(Keyword::Left)?,
		};
		self.consume_keyword(Keyword::Lookup)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier()?.fragment;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstLookup {
			token,
			join_type,
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(start),
		})
	}
}

#[cfg(test)]
pub mod tests;
