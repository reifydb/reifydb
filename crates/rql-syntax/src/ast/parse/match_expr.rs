// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use super::Parser;
use crate::{
	ast::ast::expression::{AstMatch, AstMatchArm},
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_match(&mut self) -> Result<AstMatch, ValueError> {
		let token = self.consume_keyword(Keyword::Match)?;

		let subject = if !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly) {
			None
		} else {
			Some(Box::new(self.parse_condition(|parser| parser.parse_node(Precedence::None))?))
		};

		self.consume_operator(Operator::OpenCurly)?;

		let mut arms = Vec::new();
		loop {
			self.skip_new_line()?;

			if self.is_eof() {
				let fragment = self.tokens.fragment(&token);
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "expected '}' to close MATCH".to_string(),
					},
					message: format!(
						"Unexpected token: expected {}, got {}",
						"expected '}' to close MATCH",
						fragment.text()
					),
					fragment,
				}));
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				self.advance()?;
				break;
			}

			arms.push(self.parse_match_arm(subject.is_some())?);

			if !self.is_eof() {
				self.consume_if(TokenKind::Separator(Separator::Comma))?;
			}
		}

		Ok(AstMatch {
			token: self.tokens.fragment(&token),
			subject,
			arms,
		})
	}

	fn parse_match_arm(&mut self, has_subject: bool) -> Result<AstMatchArm, ValueError> {
		self.skip_new_line()?;

		if !self.is_eof() && self.current()?.is_keyword(Keyword::Else) {
			self.advance()?;
			self.consume_operator(Operator::Arrow)?;
			let result = self.parse_let_value()?;
			return Ok(AstMatchArm::Else {
				result,
			});
		}

		let expr = self.parse_node(Precedence::None)?;

		let guard = if !self.is_eof() && self.current()?.is_keyword(Keyword::If) {
			self.advance()?;
			Some(Box::new(self.parse_node(Precedence::None)?))
		} else {
			None
		};

		self.consume_operator(Operator::Arrow)?;

		let result = self.parse_let_value()?;

		if has_subject {
			Ok(AstMatchArm::Value {
				pattern: Box::new(expr),
				guard,
				result,
			})
		} else {
			Ok(AstMatchArm::Condition {
				condition: Box::new(expr),
				guard,
				result,
			})
		}
	}
}
