// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{ValueError, diagnostic::query::too_many_columns},
	fragment::Fragment,
	return_error,
	value::column_count::ColumnCount,
};

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstBetween, AstInfix, AstVariable, InfixOperator},
		},
		parse::Parser,
	},
	diagnostic::{AstError, OperationKind},
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_between(&mut self, value: Ast) -> Result<AstBetween, ValueError> {
		let token = self.consume_keyword(Keyword::Between)?;
		let lower = Box::new(self.parse_node(Precedence::Comparison)?);
		self.consume_operator(Operator::And)?;
		let upper = Box::new(self.parse_node(Precedence::Comparison)?);

		Ok(AstBetween {
			token: self.tokens.fragment(&token),
			value: Box::new(value),
			lower,
			upper,
		})
	}

	pub(crate) fn parse_in(&mut self, value: Ast, negated: bool) -> Result<AstInfix, ValueError> {
		if negated {
			self.consume_operator(Operator::Not)?;
		}
		let in_token = self.consume_keyword(Keyword::In)?;
		let right = if self.current()?.kind == TokenKind::Variable {
			Ast::Variable(AstVariable {
				token: self.advance().map(|t| self.tokens.fragment(&t))?,
			})
		} else {
			Ast::List(self.parse_list()?)
		};

		let operator = if negated {
			InfixOperator::NotIn(self.tokens.fragment(&in_token))
		} else {
			InfixOperator::In(self.tokens.fragment(&in_token))
		};

		Ok(AstInfix {
			token: value.token().clone(),
			left: Box::new(value),
			operator,
			right: Box::new(right),
			full_fragment: Fragment::None,
		})
	}

	pub(crate) fn parse_contains(&mut self, value: Ast) -> Result<AstInfix, ValueError> {
		let contains_token = self.consume_keyword(Keyword::Contains)?;
		let right = Ast::List(self.parse_list()?);

		Ok(AstInfix {
			token: value.token().clone(),
			left: Box::new(value),
			operator: InfixOperator::Contains(self.tokens.fragment(&contains_token)),
			right: Box::new(right),
			full_fragment: Fragment::None,
		})
	}

	pub(crate) fn refuse_too_many_columns(&self, parsed: usize) -> Result<(), ValueError> {
		if parsed < ColumnCount::MAX.columns() {
			return Ok(());
		}
		return_error!(too_many_columns(self.current().map(|t| self.tokens.fragment(&t))?))
	}

	pub(crate) fn parse_expressions(
		&mut self,
		allow_colon_alias: bool,
		break_on: Option<Keyword>,
	) -> Result<(Vec<Ast>, bool), ValueError> {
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
			self.refuse_too_many_columns(nodes.len())?;
			if let Some(kw) = break_on
				&& !self.is_eof() && self.current()?.is_keyword(kw)
			{
				break;
			}

			if allow_colon_alias {
				if let Some(result) = self.try_parse_colon_alias() {
					nodes.push(result?);
				} else {
					nodes.push(self.parse_node(Precedence::Assignment)?);
				}
			} else {
				nodes.push(self.parse_node(Precedence::Assignment)?);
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
					fragment: self.current().map(|t| self.tokens.fragment(&t))?,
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
	) -> Result<(Token<TokenKind>, Vec<Ast>), ValueError> {
		let token = self.consume_keyword(keyword)?;

		let (nodes, has_braces) = self.parse_expressions(true, None)?;

		if !has_braces {
			return Err(AstError::OperatorMissingBraces {
				kind: op,
				fragment: self.tokens.fragment(&token),
			}
			.into());
		}

		Ok((token, nodes))
	}

	pub(crate) fn parse_keyword_with_optional_braces_single(
		&mut self,
		keyword: Keyword,
	) -> Result<(Token<TokenKind>, Box<Ast>), ValueError> {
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

		Ok((token, Box::new(node)))
	}

	fn is_colon_alias(&self) -> bool {
		if self.token_index + 1 >= self.tokens.as_slice().len() {
			return false;
		}
		let is_valid_key = self.tokens.as_slice()[self.token_index].is_identifier()
			|| matches!(self.tokens.as_slice()[self.token_index].kind, TokenKind::Keyword(_))
			|| matches!(self.tokens.as_slice()[self.token_index].kind, TokenKind::Literal(Literal::Text));
		is_valid_key && self.tokens.as_slice()[self.token_index + 1].is_operator(Operator::Colon)
	}

	pub(crate) fn try_parse_colon_alias(&mut self) -> Option<Result<Ast, ValueError>> {
		if !self.is_colon_alias() {
			return None;
		}

		Some(self.parse_colon_alias_inner())
	}

	fn parse_colon_alias_inner(&mut self) -> Result<Ast, ValueError> {
		let key = if matches!(self.tokens.as_slice()[self.token_index].kind, TokenKind::Literal(Literal::Text))
		{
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
			token: expression.token().clone(),
			left: Box::new(expression),
			operator: InfixOperator::As(self.tokens.fragment(&colon_token)),
			right: Box::new(key),
			full_fragment: Fragment::None,
		}))
	}
}
