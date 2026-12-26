// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			column::AstType,
			control::{AstDefFunction, AstFunctionParameter, AstReturn, LetValue},
			expression::AstVariable,
		},
		parse::Parser,
	},
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator, separator::Separator, token::TokenKind},
};

impl Parser {
	pub(crate) fn parse_def_function(&mut self) -> Result<AstDefFunction, ValueError> {
		let token = self.consume_keyword(Keyword::Udf)?;
		let name = self.parse_as_identifier()?;

		self.consume_operator(Operator::OpenParen)?;
		let parameters = self.parse_function_parameters()?;
		self.consume_operator(Operator::CloseParen)?;

		let return_type = if !self.is_eof() && self.current()?.is_operator(Operator::Colon) {
			self.advance()?;
			Some(self.parse_type_annotation()?)
		} else {
			None
		};

		let body = self.parse_block()?;

		Ok(AstDefFunction {
			token: self.tokens.fragment(&token),
			name,
			parameters,
			return_type,
			body,
		})
	}

	fn parse_function_parameters(&mut self) -> Result<Vec<AstFunctionParameter>, ValueError> {
		let mut parameters = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseParen) {
				break;
			}

			let param_token = self.consume(TokenKind::Variable)?;
			let variable = AstVariable {
				token: self.tokens.fragment(&param_token),
			};

			let type_annotation = if !self.is_eof() && self.current()?.is_operator(Operator::Colon) {
				self.consume_operator(Operator::Colon)?;
				Some(self.parse_type_annotation()?)
			} else {
				None
			};

			parameters.push(AstFunctionParameter {
				token: self.tokens.fragment(&param_token),
				variable,
				type_annotation,
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseParen) {
				break;
			}
		}

		Ok(parameters)
	}

	pub(crate) fn parse_type_annotation(&mut self) -> Result<AstType, ValueError> {
		self.parse_nested(Self::parse_type_annotation_inner)
	}

	fn parse_type_annotation_inner(&mut self) -> Result<AstType, ValueError> {
		let ty_token = self.consume_identifier()?;

		if self.tokens.text(&ty_token).eq_ignore_ascii_case("option") {
			self.consume_operator(Operator::OpenParen)?;
			let inner = self.parse_type_annotation()?;
			self.consume_operator(Operator::CloseParen)?;
			return Ok(AstType::Optional(Box::new(inner)));
		}

		if !self.is_eof() && self.current()?.is_operator(Operator::OpenParen) {
			Ok(AstType::Parameterized {
				name: self.tokens.fragment(&ty_token),
				params: self.parse_type_parameters()?,
			})
		} else {
			Ok(AstType::Named(self.tokens.fragment(&ty_token)))
		}
	}

	pub(crate) fn parse_return(&mut self) -> Result<AstReturn, ValueError> {
		let token = self.consume_keyword(Keyword::Return)?;

		let value = if !self.is_eof() {
			let current = self.current()?;
			if current.is_separator(Separator::Semicolon)
				|| current.is_separator(Separator::NewLine)
				|| current.is_operator(Operator::CloseCurly)
			{
				None
			} else if current.is_operator(Operator::OpenCurly) {
				self.advance()?;
				let statement = self.parse_block_statement()?;
				self.consume_operator(Operator::CloseCurly)?;
				Some(LetValue::Statement(statement))
			} else {
				let expr = Box::new(self.parse_node(Precedence::None)?);
				Some(LetValue::Expression(expr))
			}
		} else {
			None
		};

		Ok(AstReturn {
			token: self.tokens.fragment(&token),
			value,
		})
	}
}

#[cfg(test)]
pub mod tests;
