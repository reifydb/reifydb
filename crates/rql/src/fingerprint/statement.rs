// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;
use reifydb_core::fingerprint::StatementFingerprint;
use reifydb_rql_frontend::{
	ast::ast::AstStatement,
	bump::BumpFragment,
	token::{token::TokenKind, tokenize},
};
use reifydb_value::util::hash::xxh3_128;

use super::walk::{FingerprintBuffer, fingerprint_ast_slice};

pub fn fingerprint_statement(statement: &AstStatement<'_>) -> StatementFingerprint {
	let mut buf = FingerprintBuffer::new();
	buf.write_u8(statement.has_pipes as u8);
	buf.write_u8(statement.is_output as u8);
	fingerprint_ast_slice(&mut buf, &statement.nodes);
	StatementFingerprint(xxh3_128(buf.as_bytes()))
}

pub fn normalize_statement(statement: &AstStatement<'_>) -> String {
	let source: Arc<str> = Arc::from(statement.rql);
	let bump = Bump::new();
	let tokens = match tokenize(&bump, &source) {
		Ok(t) => t,
		Err(_) => return statement.rql.to_string(),
	};

	let mut normalized = String::with_capacity(statement.rql.len());
	let mut last_end = 0;

	for token in tokens.iter() {
		if let BumpFragment::Statement {
			offset,
			source_end,
			..
		} = token.fragment
		{
			if offset > last_end {
				normalized.push_str(&statement.rql[last_end..offset]);
			}
			if matches!(token.kind, TokenKind::Literal(_)) {
				normalized.push('?');
			} else {
				normalized.push_str(&statement.rql[offset..source_end]);
			}
			last_end = source_end;
		}
	}

	if last_end < statement.rql.len() {
		normalized.push_str(&statement.rql[last_end..]);
	}

	normalized
}
