// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	ast::{
		ast::{
			Ast, AstCall, AstCallFunction,
			expression::{AstLiteralText, AstTuple},
			query::{AstList, AstLiteral},
		},
		identifier::MaybeQualifiedFunctionIdentifier,
		parse::Parser,
	},
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_call(&mut self) -> Result<AstCall, ValueError> {
		let token = self.consume_keyword(Keyword::Call)?;

		let first_ident = self.consume_identifier()?;
		let mut namespace_fragments = Vec::new();

		let mut current = first_ident;
		while self.current()?.is_operator(Operator::DoubleColon) {
			namespace_fragments.push(self.tokens.fragment(&current));
			self.advance()?;
			current = self.consume_identifier()?;
		}

		let function = if namespace_fragments.is_empty() {
			MaybeQualifiedFunctionIdentifier::new(self.tokens.fragment(&current))
		} else {
			MaybeQualifiedFunctionIdentifier::new(self.tokens.fragment(&current))
				.with_namespaces(namespace_fragments)
		};

		let arguments = self.parse_call_arguments()?;

		Ok(AstCall {
			token: self.tokens.fragment(&token),
			function,
			arguments,
		})
	}

	fn parse_call_arguments(&mut self) -> Result<AstTuple, ValueError> {
		let token = self.consume_operator(Operator::OpenParen)?;

		let mut nodes = Vec::with_capacity(4);
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseParen) {
				break;
			}
			nodes.push(self.parse_call_argument()?);
			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
				break;
			};
		}

		self.consume_operator(Operator::CloseParen)?;
		Ok(AstTuple {
			token: self.tokens.fragment(&token),
			nodes,
		})
	}

	fn parse_call_argument(&mut self) -> Result<Ast, ValueError> {
		if self.current()?.is_operator(Operator::OpenBracket) {
			let token = self.consume_operator(Operator::OpenBracket)?;

			let mut nodes = Vec::with_capacity(4);
			loop {
				self.skip_new_line()?;

				if self.is_eof() || self.current()?.is_operator(Operator::CloseBracket) {
					break;
				}
				nodes.push(self.parse_call_argument()?);
				if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
					break;
				};
			}

			self.consume_operator(Operator::CloseBracket)?;
			return Ok(Ast::List(AstList {
				token: self.tokens.fragment(&token),
				nodes,
			}));
		}

		if self.is_lone_keyword() || (self.current()?.is_identifier() && !self.is_function_call_pattern()) {
			return self.parse_qualified_name_argument();
		}

		self.parse_node(Precedence::None)
	}

	fn is_lone_keyword(&self) -> bool {
		matches!(
			&self.tokens.as_slice()[self.token_index..],
			[word, next, ..] if word.is_keyword_as_ident() && matches!(
				next.kind,
				TokenKind::Separator(Separator::Comma)
					| TokenKind::Operator(Operator::CloseParen | Operator::CloseBracket)
			)
		)
	}

	fn parse_qualified_name_argument(&mut self) -> Result<Ast, ValueError> {
		let start = self.current()?;
		let origin = self.tokens.fragment(&start);

		let segments = self.parse_double_colon_separated_identifiers()?;
		let mut joined = String::new();
		for segment in &segments {
			if !joined.is_empty() {
				joined.push_str("::");
			}
			joined.push_str(segment.text());
		}

		Ok(Ast::Literal(AstLiteral::Text(AstLiteralText {
			fragment: Fragment::derived(&joined, &origin),
			lifted: None,
		})))
	}

	pub(crate) fn parse_function_call(&mut self) -> Result<AstCallFunction, ValueError> {
		let first_ident_token = self.consume_identifier()?;
		let start_token = first_ident_token;

		if self.current()?.is_operator(Operator::OpenParen) {
			let open_paren_token = self.advance()?;

			let arguments = self.parse_tuple_call(open_paren_token)?;

			let function = MaybeQualifiedFunctionIdentifier::new(self.tokens.fragment(&first_ident_token));

			return Ok(AstCallFunction {
				token: self.tokens.fragment(&start_token),
				function,
				arguments,
				full_fragment: self.source_since(&start_token),
			});
		}

		let mut current_ident_token = first_ident_token;
		let mut namespace_fragments = Vec::new();

		while self.current()?.is_operator(Operator::DoubleColon) {
			namespace_fragments.push(self.tokens.fragment(&current_ident_token));

			self.advance()?;
			let next_ident_token = self.consume_identifier()?;

			if self.current()?.is_operator(Operator::OpenParen) {
				let open_paren_token = self.advance()?;

				let arguments = self.parse_tuple_call(open_paren_token)?;

				let function =
					MaybeQualifiedFunctionIdentifier::new(self.tokens.fragment(&next_ident_token))
						.with_namespaces(namespace_fragments);

				return Ok(AstCallFunction {
					token: self.tokens.fragment(&start_token),
					function,
					arguments,
					full_fragment: self.source_since(&start_token),
				});
			} else {
				current_ident_token = next_ident_token;
			}
		}

		unreachable!("parse_function_call called on non-function call pattern")
	}

	pub(crate) fn is_function_call_pattern(&self) -> bool {
		let tokens_len = self.tokens.as_slice().len();
		if self.token_index >= tokens_len {
			return false;
		}

		// SAFETY: `self.token_index < tokens_len` was checked immediately above.
		if !unsafe { self.tokens.as_slice().get_unchecked(self.token_index) }.is_identifier() {
			return false;
		}

		self.is_name_followed_by_call()
	}

	pub(crate) fn is_name_followed_by_call(&self) -> bool {
		let tokens_len = self.tokens.as_slice().len();
		if self.token_index + 1 < tokens_len
			// SAFETY: the short-circuiting left operand established `self.token_index + 1 < tokens_len`.
			&& unsafe { self.tokens.as_slice().get_unchecked(self.token_index + 1) }.is_operator(Operator::OpenParen)
		{
			return true;
		}

		let mut pos = self.token_index + 1;
		while pos + 2 < tokens_len {
			// SAFETY: the loop condition `pos + 2 < tokens_len` implies `pos < tokens_len`.
			if !unsafe { self.tokens.as_slice().get_unchecked(pos) }.is_operator(Operator::DoubleColon) {
				return false;
			}
			pos += 1;

			// SAFETY: the loop head established `pos + 2 < tokens_len`; after one increment
			// `pos + 1 < tokens_len`, so `pos` is in bounds.
			let token = unsafe { self.tokens.as_slice().get_unchecked(pos) };
			if !token.is_identifier() && !token.is_keyword_as_ident() {
				return false;
			}
			pos += 1;

			// SAFETY: the loop head established `pos + 2 < tokens_len`; after two increments
			// `pos < tokens_len` still holds.
			if unsafe { self.tokens.as_slice().get_unchecked(pos) }.is_operator(Operator::OpenParen) {
				return true;
			}
		}

		false
	}
}

#[cfg(test)]
pub mod tests;
