// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::fingerprint::StatementFingerprint;
use reifydb_rql_syntax::{
	ast::ast::AstStatement,
	token::{token::TokenKind, tokenize},
};
use reifydb_value::{error::ValueError, util::hash::xxh3_128};

use super::walk::{FingerprintBuffer, fingerprint_ast_slice};

pub fn fingerprint_statement(statement: &AstStatement) -> StatementFingerprint {
	let mut buf = FingerprintBuffer::new();
	buf.write_u8(statement.has_pipes as u8);
	buf.write_u8(statement.is_output as u8);
	fingerprint_ast_slice(&mut buf, &statement.nodes);
	StatementFingerprint(xxh3_128(buf.as_bytes()))
}

pub fn normalize_statement(statement: &AstStatement) -> Result<String, ValueError> {
	let rql = statement.rql.text();
	let tokens = tokenize(Arc::from(rql))?;

	let mut normalized = String::with_capacity(rql.len());
	let mut last_end = 0;

	for token in tokens.as_slice() {
		let offset = token.span.outer_start as usize;
		let source_end = token.span.outer_end as usize;
		if offset > last_end {
			normalized.push_str(&rql[last_end..offset]);
		}
		if matches!(token.kind, TokenKind::Literal(_)) {
			normalized.push('?');
		} else {
			normalized.push_str(&rql[offset..source_end]);
		}
		last_end = source_end;
	}

	if last_end < rql.len() {
		normalized.push_str(&rql[last_end..]);
	}

	Ok(normalized)
}
