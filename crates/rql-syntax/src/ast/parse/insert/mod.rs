// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			dml::{AstInsert, AstInsertWith},
			expression::AstVariable,
			query::AstFrom,
		},
		identifier::UnresolvedObjectIdentifier,
		parse::Parser,
	},
	diagnostic::{AstError, OperationKind},
	token::{keyword::Keyword, operator::Operator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_insert(&mut self) -> Result<AstInsert, ValueError> {
		let token = self.consume_keyword(Keyword::Insert)?;

		if self.is_eof() || !matches!(self.current()?.kind, TokenKind::Identifier | TokenKind::Keyword(_)) {
			return Err(AstError::InsertMissingTarget {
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

		if self.is_eof() {
			return Err(AstError::InsertMissingSource {
				fragment: self.tokens.fragment(&token),
			}
			.into());
		}

		let current = self.current()?;
		let source = if current.is_operator(Operator::OpenBracket) {
			let list = self.parse_static()?;
			Ast::From(AstFrom::Inline {
				token: list.token.clone(),
				list,
			})
		} else if matches!(current.kind, TokenKind::Variable) {
			let var_token = self.advance()?;

			if self.tokens.text(&var_token) == "$env" {
				Ast::From(AstFrom::Environment {
					token: self.tokens.fragment(&var_token),
				})
			} else {
				let variable = AstVariable {
					token: self.tokens.fragment(&var_token),
				};
				Ast::From(AstFrom::Variable {
					token: self.tokens.fragment(&var_token),
					variable,
				})
			}
		} else if current.is_keyword(Keyword::From) {
			Ast::From(self.parse_from()?)
		} else {
			return Err(AstError::InsertMissingSource {
				fragment: self.tokens.fragment(&token),
			}
			.into());
		};

		let with_options = if !self.is_eof() && self.current()?.is_keyword(Keyword::With) {
			Some(self.parse_insert_with()?)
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

		Ok(AstInsert {
			token: self.tokens.fragment(&token),
			target,
			source: Box::new(source),
			with_options,
			returning,
		})
	}

	fn parse_insert_with(&mut self) -> Result<AstInsertWith, ValueError> {
		let token = self.consume_keyword(Keyword::With)?;
		let inline = self.parse_inline()?;

		let mut deduplication_key = None;
		let mut not_before = None;

		for keyed in inline.keyed_values {
			let name = keyed.key.text().to_string();
			let slot = match name.as_str() {
				"deduplication_key" => &mut deduplication_key,
				"not_before" => &mut not_before,
				_ => {
					return Err(AstError::InsertWithUnknownOption {
						fragment: keyed.key.token.clone(),
						option: name,
					}
					.into());
				}
			};
			if slot.is_some() {
				return Err(AstError::InsertWithDuplicateOption {
					fragment: keyed.key.token.clone(),
					option: name,
				}
				.into());
			}
			*slot = Some(keyed.value);
		}

		Ok(AstInsertWith {
			token: self.tokens.fragment(&token),
			deduplication_key,
			not_before,
		})
	}
}

#[cfg(test)]
pub mod tests;
