// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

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
	bump::BumpFragment,
	diagnostic::AstError,
	token::{
		keyword::Keyword,
		operator::{
			Operator,
			Operator::{CloseBracket, OpenBracket, OpenCurly, OpenParen},
		},
		separator::Separator,
		token::TokenKind,
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_from(&mut self) -> Result<AstFrom<'bump>, ValueError> {
		let token = self.consume_keyword(Keyword::From)?;

		let is_inline = if let Ok(current) = self.current() {
			current.is_operator(OpenBracket)
		} else {
			false
		};

		if is_inline {
			Ok(AstFrom::Inline {
				token,
				list: self.parse_static()?,
			})
		} else {
			let current = self.current()?;
			match current.kind {
				TokenKind::Variable => {
					let var_token = self.advance()?;

					if var_token.fragment.text() == "$env" {
						return Ok(AstFrom::Environment {
							token,
						});
					}

					let variable = AstVariable {
						token: var_token,
					};

					return Ok(AstFrom::Variable {
						token,
						variable,
					});
				}
				TokenKind::Identifier | TokenKind::Keyword(_) => {}
				_ => {
					return Err(AstError::UnexpectedToken {
						expected: "expected identifier or variable".to_string(),
						fragment: current.fragment.to_owned(),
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
					current.is_operator(OpenCurly)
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
					BumpFragment::Statement {
						text: self.bump().alloc_str(&combined),
						offset: 0,
						source_end: 0,
						line,
						column,
					}
				};
				let (nodes, _has_braces) = self.parse_expressions(true, None)?;

				return Ok(AstFrom::Generator(AstGenerator {
					token,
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
					source = source.with_alias(alias_token.fragment);
				}

				source
			};

			let index_name = if !self.is_eof() {
				if let Ok(current) = self.current() {
					if current.is_keyword(Keyword::Using) {
						self.consume_keyword(Keyword::Using)?;
						let index_token = self.consume_identifier()?;
						Some(index_token.fragment)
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
				token,
				source,
				index_name,
			})
		}
	}

	pub(crate) fn parse_static(&mut self) -> Result<AstList<'bump>, ValueError> {
		let token = self.consume_operator(OpenBracket)?;

		let mut nodes = Vec::new();
		loop {
			self.skip_new_line()?;

			let should_break = if let Ok(current) = self.current() {
				current.is_operator(CloseBracket)
			} else {
				true
			};

			if should_break {
				break;
			}

			let current = self.current()?;
			if current.is_operator(OpenParen) {
				nodes.push(Ast::Tuple(self.parse_tuple()?));
			} else if current.is_operator(OpenCurly) {
				nodes.push(Ast::Inline(self.parse_inline_with_unique_keys()?));
			} else {
				return Err(AstError::UnexpectedToken {
					expected: "expected '{' or '(' in inline data".to_string(),
					fragment: current.fragment.to_owned(),
				}
				.into());
			}

			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(CloseBracket)?;
		Ok(AstList {
			token,
			nodes,
		})
	}
}

#[cfg(test)]
pub mod tests;
