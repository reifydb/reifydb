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
pub mod statement_count;
pub mod sub_query;
pub mod take;
pub mod tuple;
pub mod union;
pub mod update;
pub mod window;

use std::{cell::OnceCell, collections::HashSet, mem, sync::Arc};

use parse_depth::ParseDepth;
use reifydb_value::{
	error::{ValueError, diagnostic::query::duplicate_field},
	fragment::{Fragment, StatementColumn, StatementLine},
	return_error,
};
use statement_count::StatementCount;

use crate::{
	ast::ast::{
		Ast, AstStatement,
		expression::{AstInfix, InfixOperator},
	},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind, Tokens},
	},
};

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

pub fn parse(tokens: Tokens<TokenKind>) -> Result<Vec<AstStatement>, ValueError> {
	parse_numbered(tokens, Vec::new())
}

pub(crate) fn parse_numbered(
	tokens: Tokens<TokenKind>,
	numbers: Vec<Option<u32>>,
) -> Result<Vec<AstStatement>, ValueError> {
	let mut parser = Parser::new(tokens);
	parser.numbers = numbers;
	parser.parse()
}

pub(crate) fn is_block_terminated(node: &Ast) -> bool {
	matches!(node, Ast::If(_) | Ast::Match(_) | Ast::Loop(_) | Ast::While(_) | Ast::For(_) | Ast::DefFunction(_))
}

pub(crate) fn reject_duplicate_aliases(nodes: &[Ast]) -> Result<(), ValueError> {
	let mut seen: HashSet<&str> = HashSet::with_capacity(nodes.len());
	for node in nodes {
		let Ast::Infix(AstInfix {
			operator: InfixOperator::As(_),
			right,
			..
		}) = node
		else {
			continue;
		};
		let fragment = right.token();
		let name = fragment.text().trim_matches('"');
		if !seen.insert(name) {
			return_error!(duplicate_field(fragment.to_owned(), fragment.text()));
		}
	}
	Ok(())
}

pub(crate) struct Parser {
	tokens: Tokens<TokenKind>,
	token_index: usize,
	depth: usize,
	tree_depth: usize,
	statements: StatementCount,
	pipes_ahead: OnceCell<Vec<bool>>,
	numbers: Vec<Option<u32>>,
	condition_start: Option<usize>,
}

impl Parser {
	fn new(tokens: Tokens<TokenKind>) -> Self {
		Self {
			tokens,
			token_index: 0,
			depth: 0,
			tree_depth: 0,
			statements: StatementCount::default(),
			pipes_ahead: OnceCell::new(),
			numbers: Vec::new(),
			condition_start: None,
		}
	}

	pub(crate) fn source_since(&self, start: &Token<TokenKind>) -> Fragment {
		let end = if self.token_index > 0 {
			self.tokens.as_slice()[self.token_index - 1].span.outer_end
		} else {
			start.span.outer_start
		};
		Fragment::Statement {
			source: Arc::clone(self.tokens.source()),
			range: start.span.outer_start..end,
			line: StatementLine(start.span.line),
			column: StatementColumn(start.span.column),
		}
	}

	fn parse(&mut self) -> Result<Vec<AstStatement>, ValueError> {
		let mut result = Vec::with_capacity(4);
		loop {
			if self.is_eof() {
				break;
			}

			self.tree_depth = 0;
			result.push(self.parse_statement()?);
		}
		Ok(result)
	}

	pub(crate) fn count_statement(&mut self) -> Result<(), ValueError> {
		let Some(start) = self.tokens.as_slice().get(self.token_index) else {
			return Ok(());
		};
		self.statements.add_one(|| self.tokens.fragment(start))?;
		Ok(())
	}

	pub(crate) fn parse_statement(&mut self) -> Result<AstStatement, ValueError> {
		self.count_statement()?;
		let start = self.current().ok();

		let is_output = if !self.is_eof() && self.current()?.is_keyword(Keyword::Output) {
			self.advance()?;
			true
		} else {
			false
		};

		let mut nodes = Vec::with_capacity(1);
		let mut has_pipes = false;
		loop {
			if self.is_eof() || self.consume_if(TokenKind::Separator(Separator::Semicolon))?.is_some() {
				break;
			}

			let node = self.parse_stage()?;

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
						fragment: self.current().map(|t| self.tokens.fragment(&t))?,
					}
					.into());
				}
			}
		}

		let rql = start.map_or(Fragment::None, |start| self.source_since(&start));

		Ok(AstStatement {
			nodes,
			has_pipes,
			is_output,
			rql,
		})
	}

	pub(crate) fn parse_statement_content(&mut self) -> Result<AstStatement, ValueError> {
		self.count_statement()?;
		let start = self.current().ok();

		let mut nodes = Vec::with_capacity(1);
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

			nodes.push(self.parse_stage()?);
			if !self.is_eof() {
				if self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
				} else {
					self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				}
			}
		}

		let rql = start.map_or(Fragment::None, |start| self.source_since(&start));

		Ok(AstStatement {
			nodes,
			has_pipes,
			is_output: false,
			rql,
		})
	}

	pub(crate) fn parse_node(&mut self, precedence: Precedence) -> Result<Ast, ValueError> {
		self.parse_nested(|parser| {
			let siblings = mem::take(&mut parser.tree_depth);
			let node = parser.parse_node_inner(precedence)?;
			parser.tree_depth = siblings.max(parser.tree_depth + 1);
			Ok(node)
		})
	}

	pub(crate) fn parse_nested<T>(
		&mut self,
		parse: impl FnOnce(&mut Self) -> Result<T, ValueError>,
	) -> Result<T, ValueError> {
		self.depth += 1;
		if self.depth > ParseDepth::MAX.depth() {
			self.depth -= 1;
			return Err(AstError::MaxDepthExceeded {
				fragment: self.current().map(|t| self.tokens.fragment(&t))?,
			}
			.into());
		}
		let result = parse(self);
		self.depth -= 1;
		result
	}

	pub(crate) fn parse_stage(&mut self) -> Result<Ast, ValueError> {
		let node = self.parse_node(Precedence::None)?;
		self.deepen_tree()?;
		Ok(node)
	}

	fn deepen_tree(&mut self) -> Result<(), ValueError> {
		self.tree_depth += 1;
		if self.tree_depth > ParseDepth::TREE_MAX.depth() {
			let last = self.tokens.as_slice()[self.token_index - 1];
			return Err(AstError::MaxDepthExceeded {
				fragment: self.tokens.fragment(&last),
			}
			.into());
		}
		Ok(())
	}

	fn parse_node_inner(&mut self, precedence: Precedence) -> Result<Ast, ValueError> {
		let start = self.tokens.as_slice()[self.token_index..]
			.iter()
			.copied()
			.find(|token| !token.is_separator(Separator::NewLine));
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
					let Some(start) = start else {
						break;
					};
					let infix = self.parse_infix(start, left)?;
					left = Ast::Infix(infix);
				}
			}
			self.deepen_tree()?;
		}
		Ok(left)
	}
}

#[cfg(test)]
pub mod tests;
