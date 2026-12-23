// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::{
	ast::ast::AstStatement,
	token::{
		masked::{ChunkLex, MaskedLex, entry_tokens, lex_masked, run_tokens},
		token::{Span, TokenKind, Tokens},
	},
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::{Fragment, Origin, StatementColumn, StatementLine},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunMark {
	pub start: u32,
	pub len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShapeSpans {
	pub spans: Vec<Span>,
	pub runs: Vec<RunMark>,
}

impl ShapeSpans {
	pub fn of(tokens: &Tokens<TokenKind>, chunk: &ChunkLex) -> Self {
		let part = &tokens.as_slice()[chunk.tokens.clone()];
		let mut spans = Vec::new();
		let mut runs = Vec::with_capacity(chunk.runs.len());
		let mut at = 0;
		for run in &chunk.runs {
			let first = run.first_token as usize;
			let entry = entry_tokens(part, run);
			spans.extend(part[at..first].iter().map(|token| token.span));
			runs.push(RunMark {
				start: spans.len() as u32,
				len: entry as u32,
			});
			spans.extend(part[first..first + entry].iter().map(|token| token.span));
			at = first + run_tokens(entry, run.entries);
		}
		spans.extend(part[at..].iter().map(|token| token.span));
		Self {
			spans,
			runs,
		}
	}
}

#[derive(Debug)]
pub struct Rebase {
	pub cached: Arc<ShapeSpans>,
	pub source: Arc<str>,
	pub current: Arc<str>,
	pub chunk: usize,
}

impl Rebase {
	pub fn apply(&self, error: &mut ValueError) {
		let lex = lex_masked(Arc::clone(&self.current)).expect("a text that was compiled must still tokenize");
		let map = PositionMap {
			cached: &self.cached,
			source: &self.source,
			tokens: &lex.tokens,
			chunk: &lex.chunks[self.chunk],
		};
		let mut next: Option<&mut Diagnostic> = Some(&mut error.0);
		while let Some(diagnostic) = next {
			map.place(&mut diagnostic.fragment, 0);
			next = diagnostic.cause.as_deref_mut();
		}
	}
}

pub(crate) struct PositionMap<'a> {
	pub cached: &'a ShapeSpans,
	pub source: &'a Arc<str>,
	pub tokens: &'a Tokens<TokenKind>,
	pub chunk: &'a ChunkLex,
}

impl PositionMap<'_> {
	pub(crate) fn place(&self, fragment: &mut Fragment, entry: u32) {
		match fragment {
			Fragment::Statement {
				source,
				range,
				line,
				column,
			} => self.place_parts(source, range, line, column, entry),
			Fragment::Derived {
				origin,
				..
			} if Arc::ptr_eq(&origin.source, self.source) => {
				let mut moved = Origin::clone(origin);
				self.place_parts(
					&mut moved.source,
					&mut moved.range,
					&mut moved.line,
					&mut moved.column,
					entry,
				);
				*origin = Arc::new(moved);
			}
			Fragment::Derived {
				..
			}
			| Fragment::Internal {
				..
			}
			| Fragment::None => {}
		}
	}

	fn place_parts(
		&self,
		source: &mut Arc<str>,
		range: &mut Range<u32>,
		line: &mut StatementLine,
		column: &mut StatementColumn,
		entry: u32,
	) {
		if !Arc::ptr_eq(source, self.source) {
			return;
		}
		let spans = &self.cached.spans;
		let Some(first) = spans.partition_point(|span| span.outer_start <= range.start).checked_sub(1) else {
			return;
		};
		let last = spans.partition_point(|span| span.outer_start < range.end).saturating_sub(1).max(first);
		let (old_first, new_first) = (&spans[first], self.current_span(first, entry));
		let (old_last, new_last) = (&spans[last], self.current_span(last, entry));
		*range = shifted(range.start, old_first.start, new_first.start)
			..shifted(range.end, old_last.end, new_last.end);
		line.0 = shifted(line.0, old_first.line, new_first.line);
		column.0 = shifted(column.0, old_first.column, new_first.column);
		*source = Arc::clone(self.tokens.source());
	}

	fn current_span(&self, token: usize, entry: u32) -> Span {
		let token = token as u32;
		let mut added = 0;
		for (mark, run) in self.cached.runs.iter().zip(&self.chunk.runs) {
			if token < mark.start {
				break;
			}
			if token < mark.start + mark.len {
				added += entry * (mark.len + 1);
				break;
			}
			added += (run.entries - 1) * (mark.len + 1);
		}
		self.tokens.as_slice()[self.chunk.tokens.start + (token + added) as usize].span
	}
}

pub(crate) fn by_chunk(lex: &MaskedLex, statements: Vec<AstStatement>) -> Option<Vec<Vec<AstStatement>>> {
	let tokens = lex.tokens.as_slice();
	let starts: Vec<u32> = lex.chunks.iter().map(|chunk| tokens[chunk.tokens.start].span.outer_start).collect();
	let mut parts: Vec<Vec<AstStatement>> = lex.chunks.iter().map(|_| Vec::new()).collect();
	for statement in statements {
		if statement.contains_ddl() {
			return None;
		}
		let Fragment::Statement {
			range,
			..
		} = &statement.rql
		else {
			panic!("a parsed statement must hold its range in the query");
		};
		let part = starts.partition_point(|start| *start <= range.start).checked_sub(1)?;
		if starts.get(part + 1).is_some_and(|next| *next < range.end) {
			return None;
		}
		parts[part].push(statement);
	}
	Some(parts)
}

fn shifted(value: u32, from: u32, to: u32) -> u32 {
	value.wrapping_add(to).wrapping_sub(from)
}

pub(crate) fn move_fragments(expression: &mut Expression, map: &PositionMap<'_>) {
	expression.visit_fragments_mut(&mut |fragment| map.place(fragment, 0));
}
