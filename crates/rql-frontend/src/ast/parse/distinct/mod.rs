// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstDistinct, identifier::MaybeQualifiedColumnIdentifier, parse::Parser},
	token::{keyword::Keyword, operator::Operator, separator::Separator},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_distinct(&mut self) -> Result<AstDistinct<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(Keyword::Distinct)?;

		let (columns, _has_braces) = self.parse_identifiers()?;
		let with = self.parse_operator_with()?;

		Ok(AstDistinct {
			token,
			columns,
			with,
			rql: self.source_since(start),
		})
	}

	fn parse_identifiers(&mut self) -> Result<(Vec<MaybeQualifiedColumnIdentifier<'bump>>, bool), ValueError> {
		if self.is_eof() || !self.current()?.is_operator(Operator::OpenCurly) {
			return Ok((vec![], false));
		}

		self.advance()?;

		let mut identifiers = Vec::new();

		if self.current()?.is_operator(Operator::CloseCurly) {
			self.advance()?;
			return Ok((identifiers, true));
		}

		loop {
			identifiers.push(self.parse_column_identifier()?);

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

		Ok((identifiers, true))
	}
}

#[cfg(test)]
pub mod tests;
