// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod aggregate;
pub mod alter;
pub mod append;
pub mod apply;
pub mod assert;
pub mod authentication;
pub mod binding;
pub mod block;
pub mod call;
pub mod cast;
pub mod changes;
pub mod closure;
pub mod conditional;
pub mod create;
pub mod create_index;
mod cursor;
pub mod def_function;
pub mod delete;
pub mod describe;
pub mod dispatch;
pub mod distinct;
pub mod drop;
mod expressions;
pub mod extend;
pub mod filter;
pub mod from;
pub mod gate;
pub mod grant;
pub mod identifier;
pub mod identity;
pub mod infix;
pub mod inline;
pub mod insert;
pub mod join;
pub mod parse_depth;

pub mod r#let;
pub mod list;
pub mod literal;
pub mod lookup;
pub mod loop_construct;
pub mod map;
pub mod match_expr;
pub mod migrate;
pub mod operator_with;
pub mod patch;
pub mod policy;
pub mod prefix;
pub mod primary;
pub mod sink;
pub mod sort;
pub mod source;
pub mod sub_query;
pub mod take;
pub mod tuple;
pub mod update;
pub mod window;

use std::{cmp::PartialOrd, sync::Arc};

use bumpalo::Bump;
use parse_depth::ParseDepth;
use reifydb_core::error::diagnostic::query::duplicate_field;
use reifydb_value::{error::ValueError, return_error};

use crate::{
	ast::ast::{
		Ast, AstStatement,
		expression::{AstInfix, InfixOperator},
	},
	bump::BumpFragment,
	diagnostic::AstError,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub(crate) enum Precedence {
	None,
	Assignment,
	LogicOr,
	LogicAnd,
	Comparison,
	Term,
	Factor,
	Prefix,
	Call,
	Primary,
}

const fn get_precedence_for_operator(op: Operator) -> Precedence {
	match op {
		Operator::Equal => Precedence::Assignment,
		Operator::DoubleEqual
		| Operator::BangEqual
		| Operator::LeftAngle
		| Operator::LeftAngleEqual
		| Operator::RightAngle
		| Operator::RightAngleEqual => Precedence::Comparison,
		Operator::Plus | Operator::Minus => Precedence::Term,
		Operator::Asterisk | Operator::Slash | Operator::Percent => Precedence::Factor,
		Operator::OpenParen => Precedence::Call,
		Operator::Dot | Operator::DoubleColon => Precedence::Primary,
		Operator::Colon => Precedence::Assignment,
		Operator::Or | Operator::Xor => Precedence::LogicOr,
		Operator::And => Precedence::LogicAnd,
		_ => Precedence::None,
	}
}

pub fn parse<'bump>(
	bump: &'bump Bump,
	source: &'bump str,
	tokens: Vec<Token<'bump>>,
) -> Result<Vec<AstStatement<'bump>>, ValueError> {
	let mut parser = Parser::new(bump, source, tokens);
	parser.parse()
}

pub(crate) fn is_block_terminated(node: &Ast) -> bool {
	matches!(node, Ast::If(_) | Ast::Match(_) | Ast::Loop(_) | Ast::While(_) | Ast::For(_) | Ast::DefFunction(_))
}

pub(crate) fn reject_duplicate_aliases(nodes: &[Ast<'_>]) -> Result<(), ValueError> {
	let mut seen: Vec<&str> = Vec::with_capacity(nodes.len());
	for node in nodes {
		let Ast::Infix(AstInfix {
			operator: InfixOperator::As(_),
			right,
			..
		}) = node
		else {
			continue;
		};
		let fragment = &right.token().fragment;
		let name = fragment.text().trim_matches('"');
		if seen.contains(&name) {
			return_error!(duplicate_field(fragment.to_owned(), fragment.text()));
		}
		seen.push(name);
	}
	Ok(())
}

pub(crate) struct Parser<'bump> {
	bump: &'bump Bump,
	source: &'bump str,
	shared: Option<&'bump Arc<str>>,
	tokens: Vec<Token<'bump>>,
	token_index: usize,
	depth: usize,
}

impl<'bump> Parser<'bump> {
	fn new(bump: &'bump Bump, source: &'bump str, tokens: Vec<Token<'bump>>) -> Self {
		let shared = tokens.iter().find_map(|token| token.fragment.source());
		let source = shared.map(|shared| &**shared).unwrap_or(source);
		Self {
			bump,
			source,
			shared,
			tokens,
			token_index: 0,
			depth: 0,
		}
	}

	#[inline(always)]
	pub(crate) fn bump(&self) -> &'bump Bump {
		self.bump
	}

	pub(crate) fn source_since(&self, start_offset: usize) -> &'bump str {
		let end = if self.token_index > 0 {
			let prev = &self.tokens[self.token_index - 1];
			prev.fragment.source_end()
		} else {
			start_offset
		};
		&self.source[start_offset..end]
	}

	pub(crate) fn span_since(&self, start: &BumpFragment<'bump>) -> BumpFragment<'bump> {
		let text = self.source_since(start.offset());
		BumpFragment::Statement {
			source: self.shared.expect("a parsed token carries the query source"),
			text,
			offset: start.offset(),
			source_end: start.offset() + text.len(),
			line: start.line(),
			column: start.column(),
		}
	}

	fn parse(&mut self) -> Result<Vec<AstStatement<'bump>>, ValueError> {
		let mut result = Vec::with_capacity(4);
		loop {
			if self.is_eof() {
				break;
			}

			result.push(self.parse_statement()?);
		}
		Ok(result)
	}

	pub(crate) fn parse_statement(&mut self) -> Result<AstStatement<'bump>, ValueError> {
		let start_offset = if let Ok(current) = self.current() {
			current.fragment.offset()
		} else {
			self.source.len()
		};

		let is_output = if !self.is_eof() && self.current()?.is_keyword(Keyword::Output) {
			self.advance()?;
			true
		} else {
			false
		};

		let mut nodes = Vec::with_capacity(8);
		let mut has_pipes = false;
		loop {
			if self.is_eof() || self.consume_if(TokenKind::Separator(Separator::Semicolon))?.is_some() {
				break;
			}

			let node = self.parse_node(Precedence::None)?;

			let is_ddl = matches!(
				node,
				Ast::Create(_) | Ast::Alter(_) | Ast::Drop(_) | Ast::Grant(_) | Ast::Revoke(_)
			);
			let is_block_terminated = is_block_terminated(&node);

			nodes.push(node);

			if is_block_terminated && !self.current_is_operator(Operator::Pipe) {
				self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
				break;
			}

			if !self.is_eof() {
				if self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
				} else {
					self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				}

				if is_ddl
					&& !self.is_eof() && !matches!(
					self.current()?.kind,
					TokenKind::Separator(Separator::Semicolon)
						| TokenKind::Separator(Separator::NewLine)
				) {
					return Err(AstError::UnexpectedToken {
						expected: "semicolon or end of statement after DDL command".to_string(),
						fragment: self.current()?.fragment.to_owned(),
					}
					.into());
				}
			}
		}

		let rql = self.source_since(start_offset);

		Ok(AstStatement {
			nodes,
			has_pipes,
			is_output,
			rql,
		})
	}

	pub(crate) fn parse_statement_content(&mut self) -> Result<AstStatement<'bump>, ValueError> {
		let start_offset = if let Ok(current) = self.current() {
			current.fragment.offset()
		} else {
			self.source.len()
		};

		let mut nodes = Vec::with_capacity(8);
		let mut has_pipes = false;
		loop {
			if self.is_eof() {
				break;
			}

			if let Ok(current) = self.current()
				&& current.is_separator(Separator::Semicolon)
			{
				break;
			}

			nodes.push(self.parse_node(Precedence::None)?);
			if !self.is_eof() {
				if self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
				} else {
					self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				}
			}
		}

		let rql = self.source_since(start_offset);

		Ok(AstStatement {
			nodes,
			has_pipes,
			is_output: false,
			rql,
		})
	}

	pub(crate) fn parse_node(&mut self, precedence: Precedence) -> Result<Ast<'bump>, ValueError> {
		self.depth += 1;
		if self.depth > ParseDepth::MAX.depth() {
			self.depth -= 1;
			return Err(AstError::MaxDepthExceeded {
				fragment: self.current()?.fragment.to_owned(),
			}
			.into());
		}
		let result = self.parse_node_inner(precedence);
		self.depth -= 1;
		result
	}

	fn parse_node_inner(&mut self, precedence: Precedence) -> Result<Ast<'bump>, ValueError> {
		let mut left = self.parse_primary()?;

		if matches!(left, Ast::Create(_) | Ast::Alter(_) | Ast::Drop(_) | Ast::Grant(_) | Ast::Revoke(_)) {
			return Ok(left);
		}

		while !self.is_eof() {
			if precedence >= self.current_precedence()? {
				break;
			}

			enum SpecialInfix {
				Between,
				In,
				NotIn,
				Contains,
				Assign,
			}

			let special = if let Ok(current) = self.current() {
				match current.kind {
					TokenKind::Keyword(Keyword::Between) => Some(SpecialInfix::Between),
					TokenKind::Keyword(Keyword::In) => Some(SpecialInfix::In),
					TokenKind::Keyword(Keyword::Contains) => Some(SpecialInfix::Contains),
					TokenKind::Operator(Operator::Not) => {
						if self.is_next_keyword(Keyword::In) {
							Some(SpecialInfix::NotIn)
						} else {
							None
						}
					}
					TokenKind::Operator(Operator::Equal) if matches!(left, Ast::Variable(_)) => {
						Some(SpecialInfix::Assign)
					}
					_ => None,
				}
			} else {
				break;
			};

			match special {
				Some(SpecialInfix::Between) => {
					left = Ast::Between(self.parse_between(left)?);
				}
				Some(SpecialInfix::In) => {
					left = Ast::Infix(self.parse_in(left, false)?);
				}
				Some(SpecialInfix::NotIn) => {
					left = Ast::Infix(self.parse_in(left, true)?);
				}
				Some(SpecialInfix::Contains) => {
					left = Ast::Infix(self.parse_contains(left)?);
				}
				Some(SpecialInfix::Assign) => {
					left = self.parse_assign(left)?;
				}
				_ => {
					let infix = self.parse_infix(left)?;
					left = Ast::Infix(infix);
				}
			}
		}
		Ok(left)
	}
}

#[cfg(test)]
pub mod tests;
