// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::ast::{dml::*, query::*},
	bump::BumpBox,
};

use crate::fingerprint::walk::{
	FingerprintBuffer, fingerprint_ast_slice, tag,
	write::{write_operator_with, write_statement, write_unresolved_id, write_using_clause},
};

pub(crate) fn fingerprint_from(buf: &mut FingerprintBuffer, node: &AstFrom<'_>) {
	match node {
		AstFrom::Source {
			source,
			..
		} => {
			buf.write_u8(tag::FROM_SOURCE);
			write_unresolved_id(buf, source);
		}
		AstFrom::Variable {
			variable,
			..
		} => {
			buf.write_u8(tag::FROM_VARIABLE);
			buf.write_str(variable.name());
		}
		AstFrom::Environment {
			..
		} => {
			buf.write_u8(tag::FROM_ENVIRONMENT);
		}
		AstFrom::Inline {
			list,
			..
		} => {
			buf.write_u8(tag::FROM_INLINE);
			fingerprint_ast_slice(buf, &list.nodes);
		}
		AstFrom::Generator(generator) => {
			buf.write_u8(tag::FROM_GENERATOR);
			buf.write_str(generator.name.text());
			fingerprint_ast_slice(buf, &generator.nodes);
		}
	}
}

pub(crate) fn fingerprint_append(buf: &mut FingerprintBuffer, node: &AstAppend<'_>) {
	match node {
		AstAppend::IntoVariable {
			target,
			source,
			..
		} => {
			buf.write_u8(tag::APPEND_VAR);
			buf.write_str(target.name());
			match source {
				AstAppendSource::Statement(stmt) => write_statement(buf, stmt),
				AstAppendSource::Inline(list) => fingerprint_ast_slice(buf, &list.nodes),
			}
		}
		AstAppend::Query {
			with,
			..
		} => {
			buf.write_u8(tag::APPEND_QUERY);
			write_statement(buf, &with.statement);
		}
	}
}

pub(crate) fn fingerprint_join(buf: &mut FingerprintBuffer, node: &BumpBox<'_, AstJoin<'_>>) {
	match &**node {
		AstJoin::InnerJoin {
			subquery,
			using_clause,
			alias,
			with,
			..
		} => {
			buf.write_u8(tag::JOIN_INNER);
			buf.write_str(alias.text());
			write_statement(buf, &subquery.statement);
			write_using_clause(buf, using_clause);
			write_operator_with(buf, with);
		}
		AstJoin::LeftJoin {
			subquery,
			using_clause,
			alias,
			with,
			..
		} => {
			buf.write_u8(tag::JOIN_LEFT);
			buf.write_str(alias.text());
			write_statement(buf, &subquery.statement);
			write_using_clause(buf, using_clause);
			write_operator_with(buf, with);
		}
		AstJoin::NaturalJoin {
			subquery,
			join_type,
			alias,
			with,
			..
		} => {
			buf.write_u8(tag::JOIN_NATURAL);
			buf.write_u8(join_type.map_or(0, |jt| jt as u8));
			buf.write_str(alias.text());
			write_statement(buf, &subquery.statement);
			write_operator_with(buf, with);
		}
	}
}
