// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			expression::{
				AstLiteralBoolean, AstLiteralDuration, AstLiteralNone, AstLiteralNumber,
				AstLiteralTemporal, AstLiteralText,
			},
			query::AstLiteral,
		},
		parse::Parser,
	},
	token::token::Literal,
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_literal(&mut self, kind: Literal) -> Result<AstLiteral<'bump>, ValueError> {
		let token = self.consume_literal(kind)?;
		Ok(match kind {
			Literal::Number => AstLiteral::Number(AstLiteralNumber(token)),
			Literal::Text => AstLiteral::Text(AstLiteralText(token)),
			Literal::True | Literal::False => AstLiteral::Boolean(AstLiteralBoolean(token)),
			Literal::None => AstLiteral::None(AstLiteralNone(token)),
			Literal::Temporal => AstLiteral::Temporal(AstLiteralTemporal(token)),
			Literal::Duration => AstLiteral::Duration(AstLiteralDuration(token)),
		})
	}

	pub(crate) fn parse_literal_number(&mut self) -> Result<AstLiteral<'bump>, ValueError> {
		self.parse_literal(Literal::Number)
	}

	pub(crate) fn parse_literal_text(&mut self) -> Result<AstLiteral<'bump>, ValueError> {
		self.parse_literal(Literal::Text)
	}
}

#[cfg(test)]
pub mod tests;
