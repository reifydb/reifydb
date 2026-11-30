// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::error::diagnostic::query::duplicate_field;
use reifydb_value::{error::ValueError, return_error};

use crate::{
	ast::{
		ast::{AstInline, AstInlineKeyedValue},
		parse::{Parser, Precedence},
	},
	bump::BumpBox,
	token::{
		operator::{
			Operator,
			Operator::{CloseCurly, Colon},
		},
		separator::Separator::Comma,
		token::TokenKind,
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_inline(&mut self) -> Result<AstInline<'bump>, ValueError> {
		let token = self.consume_operator(Operator::OpenCurly)?;

		let mut keyed_values = Vec::with_capacity(4);
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(CloseCurly) {
				break;
			}

			let key = self.parse_identifier_with_hyphens()?;
			self.consume_operator(Colon)?;
			let value = BumpBox::new_in(self.parse_node(Precedence::None)?, self.bump());

			keyed_values.push(AstInlineKeyedValue {
				key,
				value,
			});

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Comma))?;
		}

		self.consume_operator(CloseCurly)?;
		Ok(AstInline {
			token,
			keyed_values,
		})
	}

	pub(crate) fn parse_inline_with_unique_keys(&mut self) -> Result<AstInline<'bump>, ValueError> {
		let inline = self.parse_inline()?;
		for (idx, keyed) in inline.keyed_values.iter().enumerate() {
			if inline.keyed_values[..idx].iter().any(|earlier| earlier.key.text() == keyed.key.text()) {
				return_error!(duplicate_field(
					keyed.key.token.fragment.to_owned(),
					keyed.key.token.fragment.text()
				));
			}
		}
		Ok(inline)
	}
}

#[cfg(test)]
pub mod tests;
