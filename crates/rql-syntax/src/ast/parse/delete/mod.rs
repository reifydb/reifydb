// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{Ast, dml::AstDelete},
		identifier::UnresolvedObjectIdentifier,
		parse::Parser,
	},
	diagnostic::{AstError, OperationKind},
	token::{keyword::Keyword, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_delete(&mut self) -> Result<AstDelete, ValueError> {
		let token = self.consume_keyword(Keyword::Delete)?;

		if self.is_eof() || !matches!(self.current()?.kind, TokenKind::Identifier | TokenKind::Keyword(_)) {
			return Err(AstError::DeleteMissingTarget {
				fragment: self.tokens.fragment(&token),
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

		if self.is_eof() || !self.current()?.is_keyword(Keyword::Filter) {
			return Err(AstError::DeleteMissingFilterClause {
				fragment: self.tokens.fragment(&token),
			}
			.into());
		}
		let filter = self.parse_filter()?;

		let take = if !self.is_eof() && self.current()?.is_keyword(Keyword::Take) {
			let take = self.parse_take()?;
			Some(Box::new(Ast::Take(take)))
		} else {
			None
		};

		let returning = if !self.is_eof() && self.current()?.is_keyword(Keyword::Returning) {
			let returning_token = self.advance()?;
			let (exprs, had_braces) = self.parse_expressions(true, None)?;
			if !had_braces {
				return Err(AstError::OperatorMissingBraces {
					kind: OperationKind::Returning,
					fragment: self.tokens.fragment(&returning_token),
				}
				.into());
			}
			Some(exprs)
		} else {
			None
		};

		Ok(AstDelete {
			token: self.tokens.fragment(&token),
			target,
			filter: Box::new(Ast::Filter(filter)),
			take,
			returning,
		})
	}
}

#[cfg(test)]
pub mod tests;
