// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	ast::{
		ast::{
			Ast,
			expression::AstVariable,
			query::{AstFrom, AstGenerator, AstList},
		},
		identifier::UnresolvedObjectIdentifier,
		parse::Parser,
	},
	diagnostic::AstError,
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_from(&mut self) -> Result<AstFrom, ValueError> {
		let token = self.consume_keyword(Keyword::From)?;

		let is_inline = if let Ok(current) = self.current() {
			current.is_operator(Operator::OpenBracket)
		} else {
			false
		};

		if is_inline {
			Ok(AstFrom::Inline {
				token: self.tokens.fragment(&token),
				list: self.parse_static()?,
			})
		} else {
			let current = self.current()?;
			match current.kind {
				TokenKind::Variable => {
					let var_token = self.advance()?;

					if self.tokens.text(&var_token) == "$env" {
						return Ok(AstFrom::Environment {
							token: self.tokens.fragment(&token),
						});
					}

					let variable = AstVariable {
						token: self.tokens.fragment(&var_token),
					};

					return Ok(AstFrom::Variable {
						token: self.tokens.fragment(&token),
						variable,
					});
				}
				TokenKind::Identifier | TokenKind::Keyword(_) => {}
				_ => {
					return Err(AstError::UnexpectedToken {
						expected: "expected identifier or variable".to_string(),
						fragment: self.tokens.fragment(&current),
					}
					.into());
				}
			}

			let mut segments = vec![self.parse_identifier_with_hyphens()?];
			while !self.is_eof() && self.current_expect_operator(Operator::DoubleColon).is_ok() {
				self.consume_operator(Operator::DoubleColon)?;
				segments.push(self.parse_identifier_with_hyphens()?);
			}

			let is_generator = if !self.is_eof() {
				if let Ok(current) = self.current() {
					current.is_operator(Operator::OpenCurly)
				} else {
					false
				}
			} else {
				false
			};

			if is_generator {
				let function_name = if segments.len() == 1 {
					segments.into_iter().next().unwrap().into_fragment()
				} else {
					let combined = segments
						.iter()
						.map(|s| s.fragment().text())
						.collect::<Vec<_>>()
						.join("::");
					let first = segments[0].fragment();
					let line = first.line();
					let column = first.column();
					Fragment::statement(&combined, line.0, column.0)
				};
				let (nodes, _has_braces) = self.parse_expressions(true, None)?;

				return Ok(AstFrom::Generator(AstGenerator {
					token: self.tokens.fragment(&token),
					name: function_name,
					nodes,
				}));
			}

			let source = {
				let name = segments.pop().unwrap().into_fragment();
				let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

				let mut source = UnresolvedObjectIdentifier::new(namespace, name);

				if !self.is_eof() && self.current()?.is_identifier() {
					let alias_token = self.consume_identifier()?;
					source = source.with_alias(self.tokens.fragment(&alias_token));
				}

				source
			};

			let index_name = if !self.is_eof() {
				if let Ok(current) = self.current() {
					if current.is_keyword(Keyword::Using) {
						self.consume_keyword(Keyword::Using)?;
						let index_token = self.consume_identifier()?;
						Some(self.tokens.fragment(&index_token))
					} else {
						None
					}
				} else {
					None
				}
			} else {
				None
			};

			Ok(AstFrom::Source {
				token: self.tokens.fragment(&token),
				source,
				index_name,
			})
		}
	}

	pub(crate) fn parse_static(&mut self) -> Result<AstList, ValueError> {
		let token = self.consume_operator(Operator::OpenBracket)?;

		let mut nodes = Vec::new();
		loop {
			self.skip_new_line()?;

			let should_break = if let Ok(current) = self.current() {
				current.is_operator(Operator::CloseBracket)
			} else {
				true
			};

			if should_break {
				break;
			}

			let current = self.current()?;
			if current.is_operator(Operator::OpenParen) {
				nodes.push(Ast::Tuple(self.parse_tuple()?));
			} else if current.is_operator(Operator::OpenCurly) {
				nodes.push(Ast::Inline(self.parse_inline_with_unique_keys()?));
			} else {
				return Err(AstError::UnexpectedToken {
					expected: "expected '{' or '(' in inline data".to_string(),
					fragment: self.tokens.fragment(&current),
				}
				.into());
			}

			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(Operator::CloseBracket)?;
		Ok(AstList {
			token: self.tokens.fragment(&token),
			nodes,
		})
	}
}

#[cfg(test)]
pub mod tests;
