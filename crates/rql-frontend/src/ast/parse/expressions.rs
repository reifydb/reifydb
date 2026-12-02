// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstBetween, AstInfix, AstVariable, InfixOperator},
		},
		parse::{Parser, Precedence, Precedence::Assignment},
	},
	bump::{BumpBox, BumpFragment},
	diagnostic::{AstError, OperationKind},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_between(&mut self, value: Ast<'bump>) -> Result<AstBetween<'bump>, ValueError> {
		let token = self.consume_keyword(Keyword::Between)?;
		let lower = BumpBox::new_in(self.parse_node(Precedence::Comparison)?, self.bump());
		self.consume_operator(Operator::And)?;
		let upper = BumpBox::new_in(self.parse_node(Precedence::Comparison)?, self.bump());

		Ok(AstBetween {
			token,
			value: BumpBox::new_in(value, self.bump()),
			lower,
			upper,
		})
	}

	pub(crate) fn parse_in(&mut self, value: Ast<'bump>, negated: bool) -> Result<AstInfix<'bump>, ValueError> {
		if negated {
			self.consume_operator(Operator::Not)?;
		}
		let in_token = self.consume_keyword(Keyword::In)?;
		let right = if self.current()?.kind == TokenKind::Variable {
			Ast::Variable(AstVariable {
				token: self.advance()?,
			})
		} else {
			Ast::List(self.parse_list()?)
		};

		let operator = if negated {
			InfixOperator::NotIn(in_token)
		} else {
			InfixOperator::In(in_token)
		};

		Ok(AstInfix {
			token: *value.token(),
			left: BumpBox::new_in(value, self.bump()),
			operator,
			right: BumpBox::new_in(right, self.bump()),
			full_fragment: BumpFragment::None,
		})
	}

	pub(crate) fn parse_contains(&mut self, value: Ast<'bump>) -> Result<AstInfix<'bump>, ValueError> {
		let contains_token = self.consume_keyword(Keyword::Contains)?;
		let right = Ast::List(self.parse_list()?);

		Ok(AstInfix {
			token: *value.token(),
			left: BumpBox::new_in(value, self.bump()),
			operator: InfixOperator::Contains(contains_token),
			right: BumpBox::new_in(right, self.bump()),
			full_fragment: BumpFragment::None,
		})
	}

	pub(crate) fn parse_expressions(
		&mut self,
		allow_colon_alias: bool,
		break_on: Option<Keyword>,
	) -> Result<(Vec<Ast<'bump>>, bool), ValueError> {
		let has_braces = self.current()?.is_operator(Operator::OpenCurly);

		if has_braces {
			self.advance()?;
		}

		if has_braces && !self.is_eof() && self.current()?.is_operator(Operator::CloseCurly) {
			self.advance()?;
			return Ok((Vec::new(), true));
		}

		let mut nodes = Vec::with_capacity(4);
		loop {
			if let Some(kw) = break_on
				&& !self.is_eof() && self.current()?.is_keyword(kw)
			{
				break;
			}

			if allow_colon_alias {
				if let Some(result) = self.try_parse_colon_alias() {
					nodes.push(result?);
				} else {
					nodes.push(self.parse_node(Assignment)?);
				}
			} else {
				nodes.push(self.parse_node(Assignment)?);
			}

			if self.is_eof() {
				break;
			}

			if self.current()?.is_separator(Separator::Comma) {
				self.advance()?;
			} else if has_braces && self.current()?.is_operator(Operator::CloseCurly) {
				self.advance()?;
				break;
			} else if has_braces
				&& !break_on.is_some_and(|kw| self.current().is_ok_and(|t| t.is_keyword(kw)))
			{
				return Err(AstError::UnexpectedToken {
					expected: "`,` or `}`".to_string(),
					fragment: self.current()?.fragment.to_owned(),
				}
				.into());
			} else {
				break;
			}
		}

		Ok((nodes, has_braces))
	}

	pub(crate) fn parse_keyword_with_braced_expressions(
		&mut self,
		keyword: Keyword,
		op: OperationKind,
	) -> Result<(Token<'bump>, Vec<Ast<'bump>>, &'bump str), ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(keyword)?;

		let (nodes, has_braces) = self.parse_expressions(true, None)?;

		if !has_braces {
			return Err(AstError::OperatorMissingBraces {
				kind: op,
				fragment: token.fragment.to_owned(),
			}
			.into());
		}

		Ok((token, nodes, self.source_since(start)))
	}

	pub(crate) fn parse_keyword_with_optional_braces_single(
		&mut self,
		keyword: Keyword,
	) -> Result<(Token<'bump>, BumpBox<'bump, Ast<'bump>>, &'bump str), ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(keyword)?;

		let has_braces = !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly);
		if has_braces {
			self.advance()?;
		}

		let node = if has_braces && self.current()?.is_operator(Operator::CloseCurly) {
			Ast::Nop
		} else {
			self.parse_node(Precedence::None)?
		};

		if has_braces {
			self.consume_operator(Operator::CloseCurly)?;
		}

		Ok((token, BumpBox::new_in(node, self.bump()), self.source_since(start)))
	}

	fn is_colon_alias(&self) -> bool {
		if self.token_index + 1 >= self.tokens.len() {
			return false;
		}
		let is_valid_key = self.tokens[self.token_index].is_identifier()
			|| matches!(self.tokens[self.token_index].kind, TokenKind::Keyword(_))
			|| matches!(self.tokens[self.token_index].kind, TokenKind::Literal(Literal::Text));
		is_valid_key && self.tokens[self.token_index + 1].is_operator(Operator::Colon)
	}

	pub(crate) fn try_parse_colon_alias(&mut self) -> Option<Result<Ast<'bump>, ValueError>> {
		if !self.is_colon_alias() {
			return None;
		}

		Some(self.parse_colon_alias_inner())
	}

	fn parse_colon_alias_inner(&mut self) -> Result<Ast<'bump>, ValueError> {
		let key = if matches!(self.tokens[self.token_index].kind, TokenKind::Literal(Literal::Text)) {
			Ast::Literal(self.parse_literal_text()?)
		} else {
			Ast::Identifier(self.parse_as_identifier()?)
		};
		let colon_token = self.advance()?;

		let expression = self.parse_node(Precedence::None)?;
		if matches!(expression, Ast::Nop) {
			return Err(AstError::UnexpectedEof.into());
		}

		Ok(Ast::Infix(AstInfix {
			token: *expression.token(),
			left: BumpBox::new_in(expression, self.bump()),
			operator: InfixOperator::As(colon_token),
			right: BumpBox::new_in(key, self.bump()),
			full_fragment: BumpFragment::None,
		}))
	}
}
