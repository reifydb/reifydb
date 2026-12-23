// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			query::{AstLiteral, AstTake, AstTakeValue},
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

		let take = self.parse_node(Precedence::None)?;

		if has_braces {
			self.consume_operator(Operator::CloseCurly)?;
		}

		match take {
			Ast::Literal(literal) => match literal {
				AstLiteral::Number(number) => {
					let take_value: i64 = number.fragment.text().parse().unwrap();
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
				_ => unimplemented!(),
			},
			Ast::Variable(var) => Ok(AstTake {
				token: self.tokens.fragment(&token),
				take: AstTakeValue::Variable(var.token),
			}),
			_ => unimplemented!(),
		}
	}
}

#[cfg(test)]
pub mod tests;
