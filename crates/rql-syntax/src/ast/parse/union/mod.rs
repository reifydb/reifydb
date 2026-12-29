// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use super::Parser;
use crate::{ast::ast::dml::AstUnion, token::keyword::Keyword};

impl Parser {
	pub(crate) fn parse_union(&mut self) -> Result<AstUnion, ValueError> {
		let token = self.current()?;

		self.advance()?;

		let with = self.parse_sub_query()?;
		if !self.is_eof() && self.current()?.is_keyword(Keyword::With) {
			let fragment = self.current().map(|t| self.tokens.fragment(&t))?;
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "no with-clause; union keeps no state to configure".to_string(),
				},
				message: "union does not take a with-clause".to_string(),
				fragment,
			}));
		}
		Ok(AstUnion {
			token: self.tokens.fragment(&token),
			with,
		})
	}
}

#[cfg(test)]
pub mod tests;
