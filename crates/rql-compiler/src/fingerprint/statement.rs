// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::{
	fingerprint::StatementFingerprint,
	metrics::execution::{NORMALIZED_RQL_BYTES_MAX, cut_normalized_rql},
};
use reifydb_rql_syntax::{
	ast::{ast::AstStatement, parse_tokens},
	token::{
		masked::{once_per_run, shape_hash},
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind, Tokens},
		tokenize,
	},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

pub fn statement_fingerprints(source: &Arc<str>) -> Result<Vec<(StatementFingerprint, Arc<str>)>, ValueError> {
	let tokens = tokenize(Arc::clone(source))?;
	let statements = parse_tokens(tokens.clone())?;
	Ok(statements.iter().map(|statement| fingerprint_of(&tokens, statement)).collect())
}

pub(crate) fn fingerprint_of(tokens: &Tokens<TokenKind>, statement: &AstStatement) -> (StatementFingerprint, Arc<str>) {
	let part = statement_tokens(tokens, statement);
	(StatementFingerprint(shape_hash(tokens, part).0), normalized_text(tokens, part))
}

fn statement_tokens<'a>(tokens: &'a Tokens<TokenKind>, statement: &AstStatement) -> &'a [Token<TokenKind>] {
	let Fragment::Statement {
		range,
		..
	} = &statement.rql
	else {
		panic!("a parsed statement must hold its range in the query");
	};
	let all = tokens.as_slice();
	let start = all.partition_point(|token| token.span.outer_start < range.start);
	let end = all.partition_point(|token| token.span.outer_end <= range.end);
	match &all[start..end] {
		[part @ .., last] if last.is_separator(Separator::Semicolon) => part,
		part => part,
	}
}

fn normalized_text(tokens: &Tokens<TokenKind>, part: &[Token<TokenKind>]) -> Arc<str> {
	let mut text = String::new();
	let mut after_joiner = true;
	for token in once_per_run(tokens, part) {
		if text.len() >= NORMALIZED_RQL_BYTES_MAX {
			break;
		}
		let is_joiner = token.is_operator(Operator::DoubleColon) || token.is_operator(Operator::Dot);
		if !after_joiner && !is_joiner {
			text.push(' ');
		}
		if matches!(token.kind, TokenKind::Literal(_)) {
			text.push('?');
		} else {
			let source = &tokens.source()[token.span.outer_start as usize..token.span.outer_end as usize];
			text.push_str(cut_normalized_rql(source));
		}
		after_joiner = is_joiner;
	}
	Arc::from(cut_normalized_rql(&text))
}
