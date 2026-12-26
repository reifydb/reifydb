// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			control::{AstBreak, AstContinue, AstFor, AstLoop, AstWhile},
			expression::AstVariable,
		},
		parse::Parser,
	},
	print::precedence::Precedence,
	token::{keyword::Keyword, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_loop(&mut self) -> Result<AstLoop, ValueError> {
		let token = self.consume_keyword(Keyword::Loop)?;
		let body = self.parse_block()?;
		Ok(AstLoop {
			token: self.tokens.fragment(&token),
			body,
		})
	}

	pub(crate) fn parse_while(&mut self) -> Result<AstWhile, ValueError> {
		let token = self.consume_keyword(Keyword::While)?;
		let condition = Box::new(self.parse_condition(|parser| parser.parse_node(Precedence::None))?);
		let body = self.parse_block()?;
		Ok(AstWhile {
			token: self.tokens.fragment(&token),
			condition,
			body,
		})
	}

	pub(crate) fn parse_for(&mut self) -> Result<AstFor, ValueError> {
		let token = self.consume_keyword(Keyword::For)?;

		let var_token = self.consume(TokenKind::Variable)?;
		let variable = AstVariable {
			token: self.tokens.fragment(&var_token),
		};

		self.consume_keyword(Keyword::In)?;

		let iterable = self.parse_condition(|parser| parser.parse_let_value())?;

		let body = self.parse_block()?;

		Ok(AstFor {
			token: self.tokens.fragment(&token),
			variable,
			iterable,
			body,
		})
	}

	pub(crate) fn parse_break(&mut self) -> Result<AstBreak, ValueError> {
		let token = self.consume_keyword(Keyword::Break)?;
		Ok(AstBreak {
			token: self.tokens.fragment(&token),
		})
	}

	pub(crate) fn parse_continue(&mut self) -> Result<AstContinue, ValueError> {
		let token = self.consume_keyword(Keyword::Continue)?;
		Ok(AstContinue {
			token: self.tokens.fragment(&token),
		})
	}
}
