// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::OnceCell, collections::HashMap, ops::Range, sync::Arc};

use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	util::hash::{Hash128, xxh3_128},
};

use crate::token::{
	operator::Operator,
	separator::Separator,
	token::{Literal, Token, TokenKind, Tokens},
	tokenize,
};

const TOKEN_END: u8 = 0xFF;
const RUN_VALUE: u8 = 13;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ShapeHash(pub Hash128);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunKind {
	Rows,
	Items,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Run {
	pub kind: RunKind,
	pub first_token: u32,
	pub first_lifted: u32,
	pub lifted_per_entry: u32,
	pub entries: u32,
}

#[derive(Debug, Clone)]
pub struct ChunkLex {
	pub key: ShapeHash,
	pub tokens: Range<usize>,
	pub lifted: Vec<Fragment>,
	pub runs: Vec<Run>,
}

impl ChunkLex {
	pub fn value(&self, index: u32, entry: u32) -> &Fragment {
		&self.lifted[self.position(index, entry)]
	}

	pub fn position(&self, index: u32, entry: u32) -> usize {
		let mut skipped = 0;
		for run in &self.runs {
			if index < run.first_lifted {
				break;
			}
			if index < run.first_lifted + run.lifted_per_entry {
				return (skipped + index + entry * run.lifted_per_entry) as usize;
			}
			skipped += (run.entries - 1) * run.lifted_per_entry;
		}
		(skipped + index) as usize
	}

	pub fn template_literals(&self) -> u32 {
		let repeated: u32 = self.runs.iter().map(|run| (run.entries - 1) * run.lifted_per_entry).sum();
		self.lifted.len() as u32 - repeated
	}

	pub fn entries(&self, index: u32) -> u32 {
		self.runs
			.iter()
			.find(|run| (run.first_lifted..run.first_lifted + run.lifted_per_entry).contains(&index))
			.map_or(1, |run| run.entries)
	}
}

#[derive(Debug, Clone)]
pub struct MaskedLex {
	pub tokens: Tokens<TokenKind>,
	pub chunks: Vec<ChunkLex>,
}

pub fn lex_masked(source: Arc<str>) -> Result<MaskedLex, ValueError> {
	let tokens = tokenize(source)?;
	let chunks = split_chunks(tokens.as_slice()).into_iter().map(|part| chunk_lex(&tokens, part)).collect();
	Ok(MaskedLex {
		tokens,
		chunks,
	})
}

pub fn shape_hash(tokens: &Tokens<TokenKind>, part: &[Token<TokenKind>]) -> ShapeHash {
	hash_without_repeats(tokens, part, &runs_of(tokens, part))
}

fn hash_without_repeats(tokens: &Tokens<TokenKind>, part: &[Token<TokenKind>], runs: &[Run]) -> ShapeHash {
	let mut buffer = Vec::with_capacity(part.len().min(1024) * 8);
	let mut after_minus = false;
	for (token, in_run) in without_repeats(part, runs) {
		if in_run && !after_minus && matches!(token.kind, TokenKind::Literal(_)) {
			buffer.push(RUN_VALUE);
		} else {
			buffer.push(kind_tag(token.kind));
		}
		if !matches!(token.kind, TokenKind::Literal(_)) {
			buffer.extend_from_slice(outer_text(tokens, token).as_bytes());
		}
		buffer.push(TOKEN_END);
		after_minus = token.is_operator(Operator::Minus);
	}
	ShapeHash(xxh3_128(&buffer))
}

pub fn once_per_run<'a>(
	tokens: &Tokens<TokenKind>,
	part: &'a [Token<TokenKind>],
) -> impl Iterator<Item = &'a Token<TokenKind>> + use<'a> {
	without_repeats(part, &runs_of(tokens, part)).map(|(token, _)| token)
}

fn without_repeats<'a>(
	part: &'a [Token<TokenKind>],
	runs: &[Run],
) -> impl Iterator<Item = (&'a Token<TokenKind>, bool)> + use<'a> {
	let mut pieces: Vec<(Range<usize>, bool)> = Vec::with_capacity(runs.len() * 2 + 1);
	let mut at = 0;
	for run in runs {
		let first = run.first_token as usize;
		let entry = entry_tokens(part, run);
		pieces.push((at..first, false));
		pieces.push((first..first + entry, true));
		at = first + run_tokens(entry, run.entries);
	}
	pieces.push((at..part.len(), false));
	pieces.into_iter().flat_map(move |(range, in_run)| part[range].iter().map(move |token| (token, in_run)))
}

pub fn entry_tokens(part: &[Token<TokenKind>], run: &Run) -> usize {
	match run.kind {
		RunKind::Items => 1,
		RunKind::Rows => {
			let first = run.first_token as usize;
			let close = closing_curly(part, first).expect("a row run must start at a closed row");
			close + 1 - first
		}
	}
}

pub fn run_tokens(entry: usize, entries: u32) -> usize {
	(entry + 1) * entries as usize - 1
}

fn outer_text<'a>(tokens: &'a Tokens<TokenKind>, token: &Token<TokenKind>) -> &'a str {
	&tokens.source()[token.span.outer_start as usize..token.span.outer_end as usize]
}

fn chunk_lex(tokens: &Tokens<TokenKind>, part: Range<usize>) -> ChunkLex {
	let runs = find_runs(tokens, part.clone());
	ChunkLex {
		key: hash_without_repeats(tokens, &tokens.as_slice()[part.clone()], &runs),
		tokens: part.clone(),
		lifted: tokens.as_slice()[part]
			.iter()
			.filter(|token| matches!(token.kind, TokenKind::Literal(_)))
			.map(|token| tokens.fragment(token))
			.collect(),
		runs,
	}
}

pub(crate) fn find_runs(tokens: &Tokens<TokenKind>, part: Range<usize>) -> Vec<Run> {
	runs_of(tokens, &tokens.as_slice()[part])
}

fn runs_of(tokens: &Tokens<TokenKind>, part: &[Token<TokenKind>]) -> Vec<Run> {
	let mut runs = Vec::new();
	let mut lifted = 0u32;
	let mut at = 0;
	let closers = OnceCell::new();
	while at < part.len() {
		if part[at].is_operator(Operator::OpenBracket)
			&& let Some(run) = run_at(tokens, part, at + 1, lifted, &closers)
		{
			at += 1 + run_tokens(entry_tokens(part, &run), run.entries);
			lifted += run.lifted_per_entry;
			runs.push(run);
			continue;
		}
		if matches!(part[at].kind, TokenKind::Literal(_)) {
			lifted += 1;
		}
		at += 1;
	}
	runs
}

fn run_at(
	tokens: &Tokens<TokenKind>,
	part: &[Token<TokenKind>],
	first: usize,
	lifted: u32,
	closers: &OnceCell<HashMap<usize, usize>>,
) -> Option<Run> {
	let (kind, entry) = match part.get(first)?.kind {
		TokenKind::Literal(_) => (RunKind::Items, 1),
		TokenKind::Operator(Operator::OpenCurly) => {
			let close = *closers.get_or_init(|| row_closers(part)).get(&first)?;
			(RunKind::Rows, close + 1 - first)
		}
		_ => return None,
	};
	let row = &part[first..first + entry];
	let mut entries = 1u32;
	let mut at = first + entry;
	while part.get(at)?.is_separator(Separator::Comma) {
		if part.get(at + 1)?.is_operator(Operator::CloseBracket) {
			at += 1;
			break;
		}
		let next = part.get(at + 1..at + 1 + entry)?;
		if !same_shape(tokens, row, next) {
			return None;
		}
		entries += 1;
		at += 1 + entry;
	}
	if !part.get(at)?.is_operator(Operator::CloseBracket) {
		return None;
	}
	Some(Run {
		kind,
		first_token: first as u32,
		first_lifted: lifted,
		lifted_per_entry: row.iter().filter(|token| matches!(token.kind, TokenKind::Literal(_))).count() as u32,
		entries,
	})
}

fn same_shape(tokens: &Tokens<TokenKind>, left: &[Token<TokenKind>], right: &[Token<TokenKind>]) -> bool {
	left.iter().zip(right).enumerate().all(|(index, (token, right))| match (token.kind, right.kind) {
		(TokenKind::Literal(_), TokenKind::Literal(_)) => {
			let signed = index > 0 && left[index - 1].is_operator(Operator::Minus);
			!signed || kind_tag(token.kind) == kind_tag(right.kind)
		}
		(left_kind, right_kind) => {
			kind_tag(left_kind) == kind_tag(right_kind)
				&& outer_text(tokens, token) == outer_text(tokens, right)
		}
	})
}

fn row_closers(part: &[Token<TokenKind>]) -> HashMap<usize, usize> {
	let mut closers = HashMap::new();
	let mut open = Vec::new();
	for (index, token) in part.iter().enumerate() {
		match token.kind {
			TokenKind::Operator(Operator::OpenParen | Operator::OpenBracket | Operator::OpenCurly) => {
				open.push(index)
			}
			TokenKind::Operator(Operator::CloseParen | Operator::CloseBracket | Operator::CloseCurly) => {
				if let Some(start) = open.pop()
					&& start > 0 && part[start].is_operator(Operator::OpenCurly)
					&& part[start - 1].is_operator(Operator::OpenBracket)
					&& token.is_operator(Operator::CloseCurly)
				{
					closers.insert(start, index);
				}
			}
			_ => {}
		}
	}
	closers
}

fn closing_curly(part: &[Token<TokenKind>], open: usize) -> Option<usize> {
	let mut depth = 0usize;
	for (index, token) in part.iter().enumerate().skip(open) {
		match token.kind {
			TokenKind::Operator(Operator::OpenParen | Operator::OpenBracket | Operator::OpenCurly) => {
				depth += 1
			}
			TokenKind::Operator(Operator::CloseParen | Operator::CloseBracket | Operator::CloseCurly) => {
				depth -= 1;
				if depth == 0 {
					return token.is_operator(Operator::CloseCurly).then_some(index);
				}
			}
			_ => {}
		}
	}
	None
}

fn split_chunks(tokens: &[Token<TokenKind>]) -> Vec<Range<usize>> {
	let mut depth = 0usize;
	let mut start = 0usize;
	let mut parts = Vec::new();
	for (index, token) in tokens.iter().enumerate() {
		match token.kind {
			TokenKind::Operator(Operator::OpenParen | Operator::OpenBracket | Operator::OpenCurly) => {
				depth += 1
			}
			TokenKind::Operator(Operator::CloseParen | Operator::CloseBracket | Operator::CloseCurly) => {
				depth = depth.saturating_sub(1)
			}
			_ => {}
		}
		if depth == 0 && token.is_separator(Separator::Semicolon) {
			parts.push(start..index);
			start = index + 1;
		}
	}
	parts.push(start..tokens.len());
	parts.retain(|part| !part.is_empty());
	parts
}

const fn kind_tag(kind: TokenKind) -> u8 {
	match kind {
		TokenKind::EOF => 0,
		TokenKind::Keyword(_) => 1,
		TokenKind::Identifier => 2,
		TokenKind::Operator(_) => 3,
		TokenKind::Variable => 4,
		TokenKind::Separator(_) => 5,
		TokenKind::SystemColumn => 6,
		TokenKind::Literal(Literal::Number) => 7,
		TokenKind::Literal(Literal::Text) => 8,
		TokenKind::Literal(Literal::Temporal) => 9,
		TokenKind::Literal(Literal::Duration) => 10,
		TokenKind::Literal(Literal::True | Literal::False) => 11,
		TokenKind::Literal(Literal::None) => 12,
	}
}
