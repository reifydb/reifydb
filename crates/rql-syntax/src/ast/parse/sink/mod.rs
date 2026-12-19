// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::create::{AstCreate, AstCreateSink},
		identifier::{MaybeQualifiedIdentifier, MaybeQualifiedSinkIdentifier},
		parse::Parser,
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_sink(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let sink_ident = MaybeQualifiedSinkIdentifier::new(name).with_namespace(namespace);

		self.consume_operator(Operator::As)?;
		self.consume_operator(Operator::OpenCurly)?;
		self.skip_new_line()?;

		self.consume_keyword(Keyword::From)?;
		let mut source_segments = self.parse_double_colon_separated_identifiers()?;
		let source_name = source_segments.pop().unwrap().into_fragment();
		let source_namespace: Vec<_> = source_segments.into_iter().map(|s| s.into_fragment()).collect();
		let source = MaybeQualifiedIdentifier::new(source_name).with_namespace(source_namespace);

		self.skip_new_line()?;

		self.consume_keyword(Keyword::To)?;
		let connector = self.consume_identifier().map(|t| self.tokens.fragment(&t))?;

		let config = self.parse_config_block()?;

		self.skip_new_line()?;

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Sink(AstCreateSink {
			token: self.tokens.fragment(&token),
			name: sink_ident,
			source,
			connector,
			config,
		}))
	}
}

#[cfg(test)]
mod tests;
