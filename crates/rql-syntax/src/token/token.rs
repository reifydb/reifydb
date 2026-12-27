// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use reifydb_value::fragment::{Fragment, StatementColumn, StatementLine};

use super::{keyword::Keyword, operator::Operator, separator::Separator};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
	pub start: u32,
	pub end: u32,
	pub outer_start: u32,
	pub outer_end: u32,
	pub line: u32,
	pub column: u32,
}

impl Span {
	pub fn fragment(&self, source: &Arc<str>) -> Fragment {
		Fragment::Statement {
			source: Arc::clone(source),
			range: self.start..self.end,
			line: StatementLine(self.line),
			column: StatementColumn(self.column),
		}
	}
}

#[derive(Debug, Clone, Copy)]
pub struct Token<K> {
	pub kind: K,
	pub span: Span,
}

#[derive(Debug, Clone)]
pub struct Tokens<K> {
	source: Arc<str>,
	tokens: Arc<Vec<Token<K>>>,
}

impl<K> Tokens<K> {
	pub fn new(source: Arc<str>, tokens: Vec<Token<K>>) -> Self {
		Self {
			source,
			tokens: Arc::new(tokens),
		}
	}

	pub fn source(&self) -> &Arc<str> {
		&self.source
	}

	pub fn as_slice(&self) -> &[Token<K>] {
		&self.tokens
	}

	pub fn part(&self, range: Range<usize>) -> Self
	where
		K: Clone,
	{
		Self::new(Arc::clone(&self.source), self.tokens[range].to_vec())
	}

	pub fn text(&self, token: &Token<K>) -> &str {
		&self.source[token.span.start as usize..token.span.end as usize]
	}

	pub fn fragment(&self, token: &Token<K>) -> Fragment {
		token.span.fragment(&self.source)
	}
}

impl Token<TokenKind> {
	pub fn is_eof(&self) -> bool {
		self.kind == TokenKind::EOF
	}
	pub fn is_identifier(&self) -> bool {
		self.kind == TokenKind::Identifier
	}
	pub fn is_literal(&self, literal: Literal) -> bool {
		self.kind == TokenKind::Literal(literal)
	}
	pub fn is_separator(&self, separator: Separator) -> bool {
		self.kind == TokenKind::Separator(separator)
	}
	pub fn is_keyword(&self, keyword: Keyword) -> bool {
		self.kind == TokenKind::Keyword(keyword)
	}
	pub fn is_operator(&self, operator: Operator) -> bool {
		self.kind == TokenKind::Operator(operator)
	}
	pub fn is_keyword_as_ident(&self) -> bool {
		matches!(self.kind, TokenKind::Keyword(_))
	}
	pub fn is_variable(&self) -> bool {
		self.kind == TokenKind::Variable
	}
	pub fn is_system_column(&self) -> bool {
		self.kind == TokenKind::SystemColumn
	}
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum TokenKind {
	EOF,
	Keyword(Keyword),
	Identifier,
	Literal(Literal),
	Operator(Operator),
	Variable,
	Separator(Separator),
	SystemColumn,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Literal {
	False,
	Number,
	Temporal,
	Duration,
	Text,
	True,
	None,
}
