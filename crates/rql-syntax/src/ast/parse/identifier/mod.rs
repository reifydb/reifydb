// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	ast::{
		identifier::{MaybeQualifiedColumnIdentifier, UnqualifiedIdentifier},
		parse::Parser,
	},
	diagnostic::AstError,
	token::{
		operator::Operator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_identifier(&mut self) -> Result<UnqualifiedIdentifier, ValueError> {
		let token = self.consume_identifier()?;
		Ok(UnqualifiedIdentifier::new(self.tokens.fragment(&token)))
	}

	pub(crate) fn parse_as_identifier(&mut self) -> Result<UnqualifiedIdentifier, ValueError> {
		let token = self.consume_identifier()?;
		Ok(UnqualifiedIdentifier::new(self.tokens.fragment(&token)))
	}

	pub(crate) fn parse_identifier_with_hyphens(&mut self) -> Result<UnqualifiedIdentifier, ValueError> {
		let first_token = self.advance()?;

		let is_identifier_like = |token: &Token<TokenKind>| {
			matches!(
				token.kind,
				TokenKind::Identifier | TokenKind::Keyword(_) | TokenKind::Literal(Literal::Number)
			)
		};

		if matches!(first_token.kind, TokenKind::Literal(Literal::Number)) {
			let has_hyphen_continuation = !self.is_eof()
				&& self.current_expect_operator(Operator::Minus).is_ok()
				&& self.token_index + 1 < self.tokens.as_slice().len()
				&& is_identifier_like(&self.tokens.as_slice()[self.token_index + 1]);
			if !has_hyphen_continuation {
				return Err(AstError::UnexpectedToken {
					expected: "identifier (identifiers cannot start with digits)".to_string(),
					fragment: self.tokens.fragment(&first_token),
				}
				.into());
			}
		}
		let start_line = first_token.span.line;
		let start_column = first_token.span.column;
		let first_fragment = self.tokens.fragment(&first_token);

		if self.is_eof()
			|| self.current_expect_operator(Operator::Minus).is_err()
			|| self.token_index + 1 >= self.tokens.as_slice().len()
			|| !is_identifier_like(&self.tokens.as_slice()[self.token_index + 1])
		{
			let fragment = Fragment::statement(self.tokens.text(&first_token), start_line, start_column);
			return Ok(UnqualifiedIdentifier::from_fragment(fragment));
		}

		let mut combined = String::from(self.tokens.text(&first_token));

		while !self.is_eof()
			&& self.current_expect_operator(Operator::Minus).is_ok()
			&& self.token_index + 1 < self.tokens.as_slice().len()
			&& is_identifier_like(&self.tokens.as_slice()[self.token_index + 1])
		{
			self.consume_operator(Operator::Minus)?;
			let next_token = self.advance()?;
			combined.push('-');
			combined.push_str(self.tokens.text(&next_token));
		}

		if combined.contains("--") {
			return Err(AstError::UnexpectedToken {
				expected: "identifier without consecutive hyphens".to_string(),
				fragment: first_fragment.to_owned(),
			}
			.into());
		}

		let fragment = Fragment::statement(&combined, start_line, start_column);

		Ok(UnqualifiedIdentifier::from_fragment(fragment))
	}

	pub(crate) fn parse_double_colon_separated_identifiers(
		&mut self,
	) -> Result<Vec<UnqualifiedIdentifier>, ValueError> {
		let mut segments = vec![self.parse_identifier_with_hyphens()?];
		while !self.is_eof() && self.current_expect_operator(Operator::DoubleColon).is_ok() {
			self.consume_operator(Operator::DoubleColon)?;
			segments.push(self.parse_identifier_with_hyphens()?);
		}
		Ok(segments)
	}

	pub(crate) fn parse_column_identifier(&mut self) -> Result<MaybeQualifiedColumnIdentifier, ValueError> {
		let mut ns_table_segments = self.parse_double_colon_separated_identifiers()?;

		if !self.is_eof() && self.current_expect_operator(Operator::Dot).is_ok() {
			self.consume_operator(Operator::Dot)?;
			let col = self.parse_identifier_with_hyphens()?;

			let table = ns_table_segments.pop().unwrap();
			let namespace: Vec<_> = ns_table_segments.into_iter().map(|s| s.into_fragment()).collect();

			Ok(MaybeQualifiedColumnIdentifier::with_object(
				namespace,
				table.into_fragment(),
				col.into_fragment(),
			))
		} else {
			Self::segments_to_column_identifier(ns_table_segments)
		}
	}

	fn segments_to_column_identifier(
		mut segments: Vec<UnqualifiedIdentifier>,
	) -> Result<MaybeQualifiedColumnIdentifier, ValueError> {
		match segments.len() {
			1 => {
				let col = segments.remove(0);
				Ok(MaybeQualifiedColumnIdentifier::unqualified(col.into_fragment()))
			}
			2 => {
				let table = segments.remove(0);
				let col = segments.remove(0);
				Ok(MaybeQualifiedColumnIdentifier::with_object(
					vec![],
					table.into_fragment(),
					col.into_fragment(),
				))
			}
			_ => {
				let col = segments.pop().unwrap();
				let table = segments.pop().unwrap();
				let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
				Ok(MaybeQualifiedColumnIdentifier::with_object(
					namespace,
					table.into_fragment(),
					col.into_fragment(),
				))
			}
		}
	}
}

#[cfg(test)]
pub mod tests;
