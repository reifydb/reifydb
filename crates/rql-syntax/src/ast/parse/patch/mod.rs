// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstPatch, parse::Parser},
	diagnostic::OperationKind,
	token::keyword::Keyword,
};

impl Parser {
	pub(crate) fn parse_patch(&mut self) -> Result<AstPatch, ValueError> {
		let (token, assignments, rql) =
			self.parse_keyword_with_braced_expressions(Keyword::Patch, OperationKind::Patch)?;
		Ok(AstPatch {
			token: self.tokens.fragment(&token),
			assignments,
			rql,
		})
	}
}

#[cfg(test)]
pub mod tests;
