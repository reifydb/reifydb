// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::common::JoinType;
use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::query::{AstJoin, AstJoinExpressionPair, AstUsingClause, JoinConnector},
		parse::{Parser, Precedence},
	},
	bump::{BumpBox, BumpFragment},
	diagnostic::AstError,
	token::{keyword::Keyword, operator::Operator, separator::Separator},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_join(&mut self) -> Result<AstJoin<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(Keyword::Join)?;
		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier()?.fragment;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::InnerJoin {
			token,
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(start),
		})
	}

	pub(crate) fn parse_natural_join(&mut self) -> Result<AstJoin<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(Keyword::Natural)?;

		let join_type = if self.current()?.is_keyword(Keyword::Left) {
			self.advance()?;
			Some(JoinType::Left)
		} else if self.current()?.is_keyword(Keyword::Inner) {
			self.advance()?;
			Some(JoinType::Inner)
		} else {
			None
		};

		self.consume_keyword(Keyword::Join)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier()?.fragment;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::NaturalJoin {
			token,
			subquery,
			join_type,
			alias,
			with,
			rql: self.source_since(start),
		})
	}

	pub(crate) fn parse_inner_join(&mut self) -> Result<AstJoin<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(Keyword::Inner)?;
		self.consume_keyword(Keyword::Join)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier()?.fragment;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::InnerJoin {
			token,
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(start),
		})
	}

	pub(crate) fn parse_left_join(&mut self) -> Result<AstJoin<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(Keyword::Left)?;
		self.consume_keyword(Keyword::Join)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier()?.fragment;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::LeftJoin {
			token,
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(start),
		})
	}

	pub(crate) fn parse_using_clause(&mut self) -> Result<AstUsingClause<'bump>, ValueError> {
		let using_token = self.consume_keyword(Keyword::Using)?;
		let mut pairs = Vec::new();

		loop {
			let open = self.consume_operator(Operator::OpenParen)?;
			let first = self.parse_node(Precedence::None)?;

			if !self.current()?.is_separator(Separator::Comma) {
				return Err(AstError::TokenizeError {
					message: "expected ','".to_string(),
				}
				.into());
			}
			self.advance()?;
			let second = self.parse_node(Precedence::None)?;
			let close = self.consume_operator(Operator::CloseParen)?;
			let start = open.fragment.offset();
			let end = close.fragment.source_end();
			let fragment = BumpFragment::Statement {
				source: self.shared.expect("a parsed token carries the query source"),
				text: &self.source[start..end],
				offset: start,
				source_end: end,
				line: open.fragment.line(),
				column: open.fragment.column(),
			};

			let connector = if !self.is_eof() {
				if self.current()?.is_operator(Operator::And) {
					self.advance()?;
					Some(JoinConnector::And)
				} else if self.current()?.is_operator(Operator::Or) {
					self.advance()?;
					Some(JoinConnector::Or)
				} else {
					None
				}
			} else {
				None
			};

			let has_more = connector.is_some();
			pairs.push(AstJoinExpressionPair {
				first: BumpBox::new_in(first, self.bump()),
				second: BumpBox::new_in(second, self.bump()),
				connector,
				fragment,
			});

			if !has_more {
				break;
			}
		}

		Ok(AstUsingClause {
			token: using_token,
			pairs,
		})
	}
}

#[cfg(test)]
pub mod tests;
