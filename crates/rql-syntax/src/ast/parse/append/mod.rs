// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use super::{Parser, Precedence};
use crate::{
	ast::ast::{
		Ast, AstStatement,
		dml::{AstAppend, AstAppendSource},
		expression::AstVariable,
		query::AstFrom,
	},
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_append(&mut self) -> Result<AstAppend<'bump>, ValueError> {
		let token = self.current()?;

		self.advance()?;

		if !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly) {
			let with = self.parse_sub_query()?;
			if !self.is_eof() && self.current()?.is_keyword(Keyword::With) {
				let fragment = self.current()?.fragment.to_owned();
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "no with-clause; append keeps no state to configure"
							.to_string(),
					},
					message: "append does not take a with-clause".to_string(),
					fragment,
				}));
			}
			return Ok(AstAppend::Query {
				token,
				with,
			});
		}

		let variable_token = self.current()?;
		if !matches!(variable_token.kind, TokenKind::Variable) {
			let fragment = variable_token.fragment.to_owned();
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "expected variable name starting with '$'".to_string(),
				},
				message: format!(
					"Unexpected token: expected {}, got {}",
					"expected variable name starting with '$'",
					fragment.text()
				),
				fragment,
			}));
		}
		let var_token = self.advance()?;
		let target = AstVariable {
			token: var_token,
		};

		self.consume_keyword(Keyword::From)?;

		let source = if !self.is_eof() && self.current()?.is_operator(Operator::OpenBracket) {
			AstAppendSource::Inline(self.parse_list()?)
		} else if !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly) {
			self.advance()?;
			let statement = self.parse_block_statement()?;
			self.consume_operator(Operator::CloseCurly)?;
			AstAppendSource::Statement(statement)
		} else if !self.is_eof() && matches!(self.current()?.kind, TokenKind::Variable) {
			let src_token = self.advance()?;
			let variable = AstVariable {
				token: src_token,
			};
			let first_node = Ast::From(AstFrom::Variable {
				token: src_token,
				variable,
			});

			let mut nodes = vec![first_node];
			let mut has_pipes = false;

			while !self.is_eof() {
				if let Ok(current) = self.current()
					&& current.is_separator(Separator::Semicolon)
				{
					break;
				}
				if self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
					nodes.push(self.parse_node(Precedence::None)?);
				} else {
					break;
				}
			}

			AstAppendSource::Statement(AstStatement {
				nodes,
				has_pipes,
				is_output: false,
				rql: "",
			})
		} else {
			let statement = self.parse_statement_content()?;
			AstAppendSource::Statement(statement)
		};

		Ok(AstAppend::IntoVariable {
			token,
			target,
			source,
		})
	}
}

#[cfg(test)]
pub mod tests;
