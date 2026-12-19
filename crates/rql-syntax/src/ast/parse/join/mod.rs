// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::{
	error::ValueError,
	fragment::{Fragment, StatementColumn, StatementLine},
};

use crate::{
	ast::{
		ast::query::{AstJoin, AstJoinExpressionPair, AstJoinType, AstUsingClause, JoinConnector},
		parse::Parser,
	},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator, separator::Separator},
};

impl Parser {
	pub(crate) fn parse_join(&mut self) -> Result<AstJoin, ValueError> {
		let start = self.current()?;
		let token = self.consume_keyword(Keyword::Join)?;
		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::InnerJoin {
			token: self.tokens.fragment(&token),
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(&start),
		})
	}

	pub(crate) fn parse_natural_join(&mut self) -> Result<AstJoin, ValueError> {
		let start = self.current()?;
		let token = self.consume_keyword(Keyword::Natural)?;

		let join_type = if self.current()?.is_keyword(Keyword::Left) {
			self.advance()?;
			Some(AstJoinType::Left)
		} else if self.current()?.is_keyword(Keyword::Inner) {
			self.advance()?;
			Some(AstJoinType::Inner)
		} else {
			None
		};

		self.consume_keyword(Keyword::Join)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::NaturalJoin {
			token: self.tokens.fragment(&token),
			subquery,
			join_type,
			alias,
			with,
			rql: self.source_since(&start),
		})
	}

	pub(crate) fn parse_inner_join(&mut self) -> Result<AstJoin, ValueError> {
		let start = self.current()?;
		let token = self.consume_keyword(Keyword::Inner)?;
		self.consume_keyword(Keyword::Join)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::InnerJoin {
			token: self.tokens.fragment(&token),
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(&start),
		})
	}

	pub(crate) fn parse_left_join(&mut self) -> Result<AstJoin, ValueError> {
		let start = self.current()?;
		let token = self.consume_keyword(Keyword::Left)?;
		self.consume_keyword(Keyword::Join)?;

		let subquery = self.parse_sub_query()?;

		self.consume_operator(Operator::As)?;
		let alias = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;

		let using_clause = self.parse_using_clause()?;
		let with = self.parse_operator_with()?;

		Ok(AstJoin::LeftJoin {
			token: self.tokens.fragment(&token),
			subquery,
			using_clause,
			alias,
			with,
			rql: self.source_since(&start),
		})
	}

	pub(crate) fn parse_using_clause(&mut self) -> Result<AstUsingClause, ValueError> {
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
			let fragment = Fragment::Statement {
				source: Arc::clone(self.tokens.source()),
				range: open.span.outer_start..close.span.outer_end,
				line: StatementLine(open.span.line),
				column: StatementColumn(open.span.column),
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
				first: Box::new(first),
				second: Box::new(second),
				connector,
				fragment,
			});

			if !has_more {
				break;
			}
		}

		Ok(AstUsingClause {
			token: self.tokens.fragment(&using_token),
			pairs,
		})
	}
}

#[cfg(test)]
pub mod tests;
