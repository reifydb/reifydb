// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstSort, parse::Parser},
	diagnostic::{AstError, OperationKind},
	token::{keyword::Keyword, operator::Operator, separator::Separator},
};

impl Parser {
	pub(crate) fn parse_sort(&mut self) -> Result<AstSort, ValueError> {
		let start = self.current()?;
		let token = self.consume_keyword(Keyword::Sort)?;

		if self.is_eof() || !self.current()?.is_operator(Operator::OpenCurly) {
			return Err(AstError::OperatorMissingBraces {
				kind: OperationKind::Sort,
				fragment: self.tokens.fragment(&token),
			}
			.into());
		}
		self.advance()?;

		let mut columns = Vec::new();
		let mut directions = Vec::new();

		if !self.is_eof() && self.current()?.is_operator(Operator::CloseCurly) {
			self.advance()?;
			return Ok(AstSort {
				token: self.tokens.fragment(&token),
				columns,
				directions,
				rql: self.source_since(&start),
			});
		}

		loop {
			columns.push(self.parse_column_identifier()?);

			if !self.is_eof()
				&& !self.current()?.is_separator(Separator::Comma)
				&& !self.current()?.is_operator(Operator::CloseCurly)
			{
				if self.current()?.is_operator(Operator::Colon) {
					self.advance()?;
					if self.current()?.is_keyword(Keyword::Asc)
						|| self.current()?.is_keyword(Keyword::Desc)
					{
						let token = self.current()?;
						self.advance()?;
						directions.push(Some(self.tokens.fragment(&token)));
					} else {
						directions.push(None);
					}
				} else {
					directions.push(None);
				}
			} else {
				directions.push(None);
			}

			if self.is_eof() {
				break;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				self.advance()?;
				break;
			}

			if self.current()?.is_separator(Separator::Comma) {
				self.advance()?;
			} else {
				break;
			}
		}

		Ok(AstSort {
			token: self.tokens.fragment(&token),
			columns,
			directions,
			rql: self.source_since(&start),
		})
	}
}

#[cfg(test)]
pub mod tests;
