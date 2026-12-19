// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{Ast, dml::AstUpdate},
		identifier::UnresolvedObjectIdentifier,
		parse::{Parser, reject_duplicate_aliases},
	},
	bump::BumpBox,
	diagnostic::{AstError, OperationKind},
	token::{keyword::Keyword, operator::Operator, token::TokenKind},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_update(&mut self) -> Result<AstUpdate<'bump>, ValueError> {
		let token = self.consume_keyword(Keyword::Update)?;

		if self.is_eof() || !matches!(self.current()?.kind, TokenKind::Identifier | TokenKind::Keyword(_)) {
			return Err(AstError::UpdateMissingAssignmentsBlock {
				fragment: token.fragment.to_owned(),
			}
			.into());
		}

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let target = if segments.len() > 1 {
			let name = segments.pop().unwrap().into_fragment();
			let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
			UnresolvedObjectIdentifier::new(namespace, name)
		} else {
			UnresolvedObjectIdentifier::new(vec![], segments.remove(0).into_fragment())
		};

		if self.is_eof() || !self.current()?.is_operator(Operator::OpenCurly) {
			return Err(AstError::UpdateMissingAssignmentsBlock {
				fragment: token.fragment.to_owned(),
			}
			.into());
		}
		let (assignments, _) = self.parse_expressions(true, None)?;
		reject_duplicate_aliases(&assignments)?;
		if assignments.is_empty() {
			return Err(AstError::UpdateEmptyAssignmentsBlock {
				fragment: token.fragment.to_owned(),
			}
			.into());
		}

		if self.is_eof() || !self.current()?.is_keyword(Keyword::Filter) {
			return Err(AstError::UpdateMissingFilterClause {
				fragment: token.fragment.to_owned(),
			}
			.into());
		}
		let filter = self.parse_filter()?;

		let take = if !self.is_eof() && self.current()?.is_keyword(Keyword::Take) {
			let take = self.parse_take()?;
			Some(BumpBox::new_in(Ast::Take(take), self.bump()))
		} else {
			None
		};

		let returning = if !self.is_eof() && self.current()?.is_keyword(Keyword::Returning) {
			let returning_token = self.advance()?;
			let (exprs, had_braces) = self.parse_expressions(true, None)?;
			if !had_braces {
				return Err(AstError::OperatorMissingBraces {
					kind: OperationKind::Returning,
					fragment: returning_token.fragment.to_owned(),
				}
				.into());
			}
			Some(exprs)
		} else {
			None
		};

		Ok(AstUpdate {
			token,
			target,
			assignments,
			filter: BumpBox::new_in(Ast::Filter(filter), self.bump()),
			take,
			returning,
		})
	}
}

#[cfg(test)]
pub mod tests;
