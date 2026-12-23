// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ShapeHash(pub Hash128);

#[derive(Debug, Clone)]
pub struct ChunkLex {
	pub key: ShapeHash,
	pub lifted: Vec<Fragment>,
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
	let mut buffer = Vec::with_capacity(part.len() * 8);
	for token in part {
		buffer.push(kind_tag(token.kind));
		if !matches!(token.kind, TokenKind::Literal(_)) {
			let written = token.span.outer_start as usize..token.span.outer_end as usize;
			buffer.extend_from_slice(&tokens.source().as_bytes()[written]);
		}
		buffer.push(TOKEN_END);
	}
	ShapeHash(xxh3_128(&buffer))
}

fn chunk_lex(tokens: &Tokens<TokenKind>, part: &[Token<TokenKind>]) -> ChunkLex {
	ChunkLex {
		key: shape_hash(tokens, part),
		lifted: part
			.iter()
			.filter(|token| matches!(token.kind, TokenKind::Literal(_)))
			.map(|token| tokens.fragment(token))
			.collect(),
	}
}

fn split_chunks(tokens: &[Token<TokenKind>]) -> Vec<&[Token<TokenKind>]> {
	let mut depth = 0usize;
	tokens.split(|token| {
		match token.kind {
			TokenKind::Operator(Operator::OpenParen | Operator::OpenBracket | Operator::OpenCurly) => {
				depth += 1
			}
			TokenKind::Operator(Operator::CloseParen | Operator::CloseBracket | Operator::CloseCurly) => {
				depth = depth.saturating_sub(1)
			}
			_ => {}
		}
		depth == 0 && token.is_separator(Separator::Semicolon)
	})
	.filter(|part| !part.is_empty())
	.collect()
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
