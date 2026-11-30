// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::AstApply,
		parse::{Parser, Precedence},
	},
	diagnostic::{AstError, OperationKind},
	token::{keyword::Keyword, operator::Operator, separator::Separator},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_apply(&mut self) -> Result<AstApply<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(Keyword::Apply)?;

		let operator = self.parse_as_identifier()?;

		if self.is_eof() || !self.current()?.is_operator(Operator::OpenCurly) {
			return Err(AstError::OperatorMissingBraces {
				kind: OperationKind::Apply,
				fragment: token.fragment.to_owned(),
			}
			.into());
		}

		self.advance()?;

		let mut params = Vec::new();

		if !self.current()?.is_operator(Operator::CloseCurly) {
			loop {
				params.push(self.parse_node(Precedence::None)?);

				if self.current()?.is_separator(Separator::Comma) {
					self.advance()?;
					if self.current()?.is_operator(Operator::CloseCurly) {
						break;
					}
				} else {
					break;
				}
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		let with = self.parse_operator_with()?;

		Ok(AstApply {
			token,
			operator,
			params,
			with,
			rql: self.source_since(start),
		})
	}
}

#[cfg(test)]
pub mod tests;
