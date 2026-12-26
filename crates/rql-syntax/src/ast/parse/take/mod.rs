// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			query::{AstFrom, AstLiteral, AstTake, AstTakeValue},
		},
		parse::Parser,
	},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator},
};

impl Parser {
	pub(crate) fn parse_take(&mut self) -> Result<AstTake, ValueError> {
		let token = self.consume_keyword(Keyword::Take)?;

		let has_braces = !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly);

		if has_braces {
			self.advance()?;
		}

		let count = self.current()?;
		let take = self.parse_node(Precedence::None)?;

		if has_braces {
			self.consume_operator(Operator::CloseCurly)?;
		}

		let unexpected = AstError::UnexpectedToken {
			expected: "a whole number or a variable".to_string(),
			fragment: self.tokens.fragment(&count),
		};

		match take {
			Ast::Literal(AstLiteral::Number(number)) => {
				let Ok(take_value) = number.fragment.text().parse::<i64>() else {
					return Err(unexpected.into());
				};
				if take_value < 0 {
					return Err(AstError::TakeNegativeValue {
						fragment: number.fragment.to_owned(),
					}
					.into());
				}
				Ok(AstTake {
					token: self.tokens.fragment(&token),
					take: AstTakeValue::Literal(take_value as usize),
				})
			}
			Ast::Variable(variable)
			| Ast::From(AstFrom::Variable {
				variable,
				..
			}) => Ok(AstTake {
				token: self.tokens.fragment(&token),
				take: AstTakeValue::Variable(variable.token),
			}),
			_ => Err(unexpected.into()),
		}
	}
}

#[cfg(test)]
pub mod tests;
