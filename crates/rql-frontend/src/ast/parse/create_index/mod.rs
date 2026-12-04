// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{common::IndexType, sort::SortDirection};
use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			column::{AstCreateIndex, AstIndexColumn},
			create::AstCreate,
		},
		identifier::MaybeQualifiedIndexIdentifier,
		parse::{Parser, Precedence},
	},
	bump::BumpBox,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn peek_is_index_creation(&mut self) -> Result<bool, ValueError> {
		Ok(matches!(
			self.current()?.kind,
			TokenKind::Keyword(Keyword::Index) | TokenKind::Keyword(Keyword::Unique)
		))
	}

	pub(crate) fn parse_create_index(
		&mut self,
		create_token: Token<'bump>,
	) -> Result<AstCreate<'bump>, ValueError> {
		let index_type = self.parse_index_type()?;

		let name_token = self.consume_identifier()?;

		self.consume_keyword(Keyword::On)?;

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let table_fragment = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		let index = MaybeQualifiedIndexIdentifier::new(table_fragment, name_token.fragment)
			.with_namespace(namespace);

		let columns = self.parse_index_columns()?;

		let mut filters = Vec::new();
		while self.consume_if(TokenKind::Keyword(Keyword::Filter))?.is_some() {
			filters.push(BumpBox::new_in(self.parse_node(Precedence::None)?, self.bump()));
		}

		let map = if self.consume_if(TokenKind::Keyword(Keyword::Map))?.is_some() {
			Some(BumpBox::new_in(self.parse_node(Precedence::None)?, self.bump()))
		} else {
			None
		};

		Ok(AstCreate::Index(AstCreateIndex {
			token: create_token,
			index_type,
			index,
			columns,
			filters,
			map,
		}))
	}

	fn parse_index_type(&mut self) -> Result<IndexType, ValueError> {
		if self.consume_if(TokenKind::Keyword(Keyword::Unique))?.is_some() {
			self.consume_keyword(Keyword::Index)?;
			Ok(IndexType::Unique)
		} else {
			self.consume_keyword(Keyword::Index)?;
			Ok(IndexType::Index)
		}
	}

	fn parse_index_columns(&mut self) -> Result<Vec<AstIndexColumn<'bump>>, ValueError> {
		let mut columns = Vec::new();

		self.consume_operator(Operator::OpenCurly)?;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let column = self.parse_column_identifier()?;

			let order = if self.consume_if(TokenKind::Operator(Operator::Colon))?.is_some() {
				if self.consume_if(TokenKind::Keyword(Keyword::Asc))?.is_some() {
					Some(SortDirection::Asc)
				} else if self.consume_if(TokenKind::Keyword(Keyword::Desc))?.is_some() {
					Some(SortDirection::Desc)
				} else {
					None
				}
			} else {
				None
			};

			columns.push(AstIndexColumn {
				column,
				order,
			});

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(columns)
	}
}

#[cfg(test)]
pub mod tests;
