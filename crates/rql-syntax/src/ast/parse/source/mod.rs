// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::create::{AstConfigPair, AstCreate, AstCreateSource},
		identifier::{MaybeQualifiedIdentifier, MaybeQualifiedSourceIdentifier},
		parse::Parser,
	},
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_source(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let object_ident = MaybeQualifiedSourceIdentifier::new(name).with_namespace(namespace);

		self.consume_operator(Operator::As)?;
		self.consume_operator(Operator::OpenCurly)?;
		self.skip_new_line()?;

		self.consume_keyword(Keyword::From)?;
		let connector = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;

		let config = self.parse_config_block()?;

		self.skip_new_line()?;

		self.consume_keyword(Keyword::To)?;
		let mut target_segments = self.parse_double_colon_separated_identifiers()?;
		let target_name = target_segments.pop().unwrap().into_fragment();
		let target_namespace: Vec<_> = target_segments.into_iter().map(|s| s.into_fragment()).collect();
		let target = MaybeQualifiedIdentifier::new(target_name).with_namespace(target_namespace);

		self.skip_new_line()?;

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Source(AstCreateSource {
			token: self.tokens.fragment(&token),
			name: object_ident,
			connector,
			config,
			target,
		}))
	}

	pub(crate) fn parse_config_block(&mut self) -> Result<Vec<AstConfigPair>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut pairs = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;
			self.consume_operator(Operator::Colon)?;

			let value = self.parse_node(Precedence::None)?;

			pairs.push(AstConfigPair {
				key,
				value,
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(pairs)
	}
}

#[cfg(test)]
mod tests;
