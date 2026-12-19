// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			alter::AstAlter,
			create::AstCreate,
			drop::AstDrop,
			identity::{
				AstAlterPolicy, AstAlterPolicyAction, AstCreatePolicy, AstDropPolicy,
				AstPolicyOperationEntry, AstPolicyScope, AstPolicyTargetType,
			},
		},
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
	pub(crate) fn parse_create_policy(
		&mut self,
		token: Token<TokenKind>,
		target_type: AstPolicyTargetType,
	) -> Result<AstCreate, ValueError> {
		let name = if !self.is_eof()
			&& self.current()?.is_identifier()
			&& !self.current()?.is_keyword(Keyword::On)
		{
			Some(self.advance().map(|t| self.tokens.fragment(&t))?)
		} else {
			None
		};

		let scope = if target_type == AstPolicyTargetType::Session {
			AstPolicyScope::Global
		} else if (self.consume_if(TokenKind::Keyword(Keyword::On))?).is_some() {
			self.parse_policy_scope()?
		} else {
			AstPolicyScope::Global
		};

		self.skip_new_line()?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut operations = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.is_eof() || self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let op_token = if self.current()?.is_identifier() {
				self.advance()?
			} else {
				self.consume_identifier()?
			};

			self.consume_operator(Operator::Colon)?;
			self.skip_new_line()?;

			self.consume_operator(Operator::OpenCurly)?;
			let body_start_pos = self.token_index;

			let body = self.parse_policy_body()?;

			let body_end_pos = self.token_index;
			let body_source = if body_start_pos < body_end_pos {
				let start = self.tokens.as_slice()[body_start_pos].span.outer_start as usize;
				let end = self.tokens.as_slice()[body_end_pos - 1].span.outer_start as usize
					+ self.tokens.text(&self.tokens.as_slice()[body_end_pos - 1]).len();
				self.tokens.source()[start..end].trim().to_string()
			} else {
				String::new()
			};

			self.consume_operator(Operator::CloseCurly)?;

			operations.push(AstPolicyOperationEntry {
				operation: self.tokens.fragment(&op_token),
				body,
				body_source,
			});

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Policy(AstCreatePolicy {
			token: self.tokens.fragment(&token),
			name,
			target_type,
			scope,
			operations,
		}))
	}

	fn parse_policy_scope(&mut self) -> Result<AstPolicyScope, ValueError> {
		let segments = self.parse_double_colon_separated_identifiers()?;
		let fragments: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		if fragments.len() == 1 {
			Ok(AstPolicyScope::NamespaceWide(fragments.into_iter().next().unwrap()))
		} else {
			Ok(AstPolicyScope::Specific(fragments))
		}
	}

	fn parse_policy_body(&mut self) -> Result<Vec<Ast>, ValueError> {
		let mut nodes = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			nodes.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
			}
		}

		Ok(nodes)
	}

	pub(crate) fn parse_alter_policy(
		&mut self,
		token: Token<TokenKind>,
		target_type: AstPolicyTargetType,
	) -> Result<AstAlter, ValueError> {
		let name_token = self.consume_identifier()?;

		let action = if (self.consume_if(TokenKind::Keyword(Keyword::Enable))?).is_some() {
			AstAlterPolicyAction::Enable
		} else {
			self.consume_keyword(Keyword::Disable)?;
			AstAlterPolicyAction::Disable
		};

		Ok(AstAlter::Policy(AstAlterPolicy {
			token: self.tokens.fragment(&token),
			target_type,
			name: self.tokens.fragment(&name_token),
			action,
		}))
	}

	pub(crate) fn parse_drop_policy(
		&mut self,
		token: Token<TokenKind>,
		target_type: AstPolicyTargetType,
	) -> Result<AstDrop, ValueError> {
		let if_exists = self.parse_if_exists()?;
		let name_token = self.consume_identifier()?;

		Ok(AstDrop::Policy(AstDropPolicy {
			token: self.tokens.fragment(&token),
			target_type,
			name: self.tokens.fragment(&name_token),
			if_exists,
		}))
	}
}

#[cfg(test)]
mod tests;
