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

impl Parser {
	pub(crate) fn parse_literal(&mut self, kind: Literal) -> Result<AstLiteral, ValueError> {
		let token = self.consume_literal(kind)?;
		let lifted = self.numbers.get(self.token_index - 1).copied().flatten();
		Ok(match kind {
			Literal::Number => AstLiteral::Number(AstLiteralNumber {
				fragment: self.tokens.fragment(&token),
				lifted,
			}),
			Literal::Text => AstLiteral::Text(AstLiteralText {
				fragment: self.tokens.fragment(&token),
				lifted,
			}),
			Literal::True | Literal::False => AstLiteral::Bool(AstLiteralBoolean {
				fragment: self.tokens.fragment(&token),
				lifted,
			}),
			Literal::None => AstLiteral::None(AstLiteralNone {
				fragment: self.tokens.fragment(&token),
				lifted,
			}),
			Literal::Temporal => AstLiteral::Temporal(AstLiteralTemporal {
				fragment: self.tokens.fragment(&token),
				lifted,
			}),
			Literal::Duration => AstLiteral::Duration(AstLiteralDuration {
				fragment: self.tokens.fragment(&token),
				lifted,
			}),
		})
	}

	pub(crate) fn parse_literal_number(&mut self) -> Result<AstLiteral, ValueError> {
		self.parse_literal(Literal::Number)
	}

	pub(crate) fn parse_literal_text(&mut self) -> Result<AstLiteral, ValueError> {
		self.parse_literal(Literal::Text)
	}
}

#[cfg(test)]
pub mod tests;
