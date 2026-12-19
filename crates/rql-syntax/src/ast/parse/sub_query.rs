// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	ast::{
		ast::{AstStatement, create_view::AstSubQuery},
		parse::Parser,
	},
	print::precedence::Precedence,
	token::operator::Operator,
};

impl Parser {
	pub(crate) fn parse_sub_query(&mut self) -> Result<AstSubQuery, ValueError> {
		let token = self.consume_operator(Operator::OpenCurly)?;
		let statement = self.parse_sub_query_statement()?;
		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstSubQuery {
			token: self.tokens.fragment(&token),
			statement,
		})
	}

	fn parse_sub_query_statement(&mut self) -> Result<AstStatement, ValueError> {
		let mut nodes = Vec::new();
		let mut has_pipes = false;

		loop {
			if self.is_eof() || self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			nodes.push(self.parse_node(Precedence::None)?);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				has_pipes = true;
			} else if !self.is_eof() && !self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		Ok(AstStatement {
			nodes,
			has_pipes,
			is_output: false,
			rql: Fragment::None,
		})
	}
}
