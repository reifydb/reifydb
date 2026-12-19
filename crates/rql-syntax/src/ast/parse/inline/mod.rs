// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{ValueError, diagnostic::query::duplicate_field},
	return_error,
};

use crate::{
	ast::{
		ast::{AstInline, AstInlineKeyedValue},
		parse::Parser,
	},
	print::precedence::Precedence,
	token::{operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_inline(&mut self) -> Result<AstInline, ValueError> {
		let token = self.consume_operator(Operator::OpenCurly)?;

		let mut keyed_values = Vec::with_capacity(4);
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.parse_identifier_with_hyphens()?;
			self.consume_operator(Operator::Colon)?;
			let value = Box::new(self.parse_node(Precedence::None)?);

			keyed_values.push(AstInlineKeyedValue {
				key,
				value,
			});

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;
		Ok(AstInline {
			token: self.tokens.fragment(&token),
			keyed_values,
		})
	}

	pub(crate) fn parse_inline_with_unique_keys(&mut self) -> Result<AstInline, ValueError> {
		let inline = self.parse_inline()?;
		for (idx, keyed) in inline.keyed_values.iter().enumerate() {
			if inline.keyed_values[..idx].iter().any(|earlier| earlier.key.text() == keyed.key.text()) {
				return_error!(duplicate_field(keyed.key.token.clone(), keyed.key.token.text()));
			}
		}
		Ok(inline)
	}
}

#[cfg(test)]
pub mod tests;
