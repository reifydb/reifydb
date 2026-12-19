// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstDescribe, parse::Parser},
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator},
};

impl Parser {
	pub(crate) fn parse_describe(&mut self) -> Result<AstDescribe, ValueError> {
		let token = self.consume_keyword(Keyword::Describe)?;
		self.consume_operator(Operator::OpenCurly)?;
		let node = Box::new(self.parse_node(Precedence::None)?);
		self.consume_operator(Operator::CloseCurly)?;
		Ok(AstDescribe::Query {
			token: self.tokens.fragment(&token),
			node,
		})
	}
}

#[cfg(test)]
pub mod tests;
