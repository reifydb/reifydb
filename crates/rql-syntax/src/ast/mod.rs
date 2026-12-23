// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{
	ast::ast::AstStatement,
	token::{
		masked::ChunkLex,
		token::{TokenKind, Tokens},
		tokenize,
	},
};

#[allow(clippy::module_inception)]
pub mod ast;
pub mod identifier;
pub(crate) mod parse;

#[instrument(name = "rql::parse", level = "trace", skip(source))]
pub fn parse(source: &Arc<str>) -> Result<Vec<AstStatement>, ValueError> {
	parse_tokens(tokenize(Arc::clone(source))?)
}

pub fn parse_lifted(tokens: Tokens<TokenKind>, chunks: &[ChunkLex]) -> Result<Vec<AstStatement>, ValueError> {
	let numbers = literal_numbers(&tokens, chunks);
	parse::parse_numbered(tokens, numbers)
}

fn literal_numbers(tokens: &Tokens<TokenKind>, chunks: &[ChunkLex]) -> Vec<Option<u32>> {
	let mut numbers = vec![None; tokens.as_slice().len()];
	for chunk in chunks {
		let mut next = 0;
		let mut literals = chunk
			.tokens
			.clone()
			.filter(|index| matches!(tokens.as_slice()[*index].kind, TokenKind::Literal(_)));
		for run in &chunk.runs {
			for index in literals.by_ref().take((run.first_lifted - next) as usize) {
				numbers[index] = Some(next);
				next += 1;
			}
			for (offset, index) in
				literals.by_ref().take((run.entries * run.lifted_per_entry) as usize).enumerate()
			{
				numbers[index] = Some(run.first_lifted + offset as u32 % run.lifted_per_entry);
			}
			next = run.first_lifted + run.lifted_per_entry;
		}
		for index in literals {
			numbers[index] = Some(next);
			next += 1;
		}
	}
	numbers
}

pub fn parse_tokens(tokens: Tokens<TokenKind>) -> Result<Vec<AstStatement>, ValueError> {
	parse::parse(tokens)
}
