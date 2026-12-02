// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::{
		ast::{column::*, control::*, create_object::*, expression::*, query::*, *},
		identifier::{
			MaybeQualifiedColumnIdentifier, MaybeQualifiedFunctionIdentifier, UnresolvedObjectIdentifier,
		},
	},
	token::token::{Literal, TokenKind},
};

use crate::fingerprint::walk::{FingerprintBuffer, fingerprint_ast, fingerprint_ast_slice, tag};

pub(crate) fn write_statement(buf: &mut FingerprintBuffer, stmt: &AstStatement<'_>) {
	buf.write_u8(stmt.has_pipes as u8);
	buf.write_u8(stmt.is_output as u8);
	fingerprint_ast_slice(buf, &stmt.nodes);
}

pub(crate) fn write_block(buf: &mut FingerprintBuffer, block: &AstBlock<'_>) {
	buf.write_u16(block.statements.len() as u16);
	for stmt in &block.statements {
		write_statement(buf, stmt);
	}
}

pub(crate) fn write_infix_op(buf: &mut FingerprintBuffer, op: &InfixOperator<'_>) {
	buf.write_u8(match op {
		InfixOperator::Add(_) => tag::OP_ADD,
		InfixOperator::Subtract(_) => tag::OP_SUBTRACT,
		InfixOperator::Multiply(_) => tag::OP_MULTIPLY,
		InfixOperator::Divide(_) => tag::OP_DIVIDE,
		InfixOperator::Rem(_) => tag::OP_REM,
		InfixOperator::Equal(_) => tag::OP_EQUAL,
		InfixOperator::NotEqual(_) => tag::OP_NOT_EQUAL,
		InfixOperator::LessThan(_) => tag::OP_LESS_THAN,
		InfixOperator::LessThanEqual(_) => tag::OP_LESS_THAN_EQUAL,
		InfixOperator::GreaterThan(_) => tag::OP_GREATER_THAN,
		InfixOperator::GreaterThanEqual(_) => tag::OP_GREATER_THAN_EQUAL,
		InfixOperator::And(_) => tag::OP_AND,
		InfixOperator::Or(_) => tag::OP_OR,
		InfixOperator::Xor(_) => tag::OP_XOR,
		InfixOperator::In(_) => tag::OP_IN,
		InfixOperator::NotIn(_) => tag::OP_NOT_IN,
		InfixOperator::Contains(_) => tag::OP_CONTAINS,
		InfixOperator::As(_) => tag::OP_AS,
		InfixOperator::Assign(_) => tag::OP_ASSIGN,
		InfixOperator::Call(_) => tag::OP_CALL,
		InfixOperator::AccessNamespace(_) => tag::OP_ACCESS_NAMESPACE,
		InfixOperator::AccessTable(_) => tag::OP_ACCESS_TABLE,
		InfixOperator::TypeAscription(_) => tag::OP_TYPE_ASCRIPTION,
	});
}

pub(crate) fn write_unresolved_id(buf: &mut FingerprintBuffer, id: &UnresolvedObjectIdentifier<'_>) {
	for ns in &id.namespace {
		buf.write_str(ns.text());
	}
	buf.write_str(id.name.text());
}

pub(crate) fn write_column_id(buf: &mut FingerprintBuffer, col: &MaybeQualifiedColumnIdentifier<'_>) {
	buf.write_str(col.name.text());
}

pub(crate) fn write_function_id(buf: &mut FingerprintBuffer, func: &MaybeQualifiedFunctionIdentifier<'_>) {
	for ns in &func.namespaces {
		buf.write_str(ns.text());
	}
	buf.write_str(func.name.text());
}

pub(crate) fn write_using_clause(buf: &mut FingerprintBuffer, clause: &AstUsingClause<'_>) {
	buf.write_u16(clause.pairs.len() as u16);
	for pair in &clause.pairs {
		fingerprint_ast(buf, &pair.first);
		fingerprint_ast(buf, &pair.second);
		buf.write_u8(pair.connector.map_or(0, |c| c as u8 + 1));
	}
}

pub(crate) fn write_let_value(buf: &mut FingerprintBuffer, value: &LetValue<'_>) {
	match value {
		LetValue::Expression(expr) => fingerprint_ast(buf, expr),
		LetValue::Statement(stmt) => write_statement(buf, stmt),
	}
}

pub(crate) fn write_match_arm(buf: &mut FingerprintBuffer, arm: &AstMatchArm<'_>) {
	match arm {
		AstMatchArm::Value {
			pattern,
			guard,
			result,
		} => {
			buf.write_u8(0x01);
			fingerprint_ast(buf, pattern);
			if let Some(g) = guard {
				fingerprint_ast(buf, g);
			}
			write_let_value(buf, result);
		}
		AstMatchArm::Condition {
			condition,
			guard,
			result,
		} => {
			buf.write_u8(0x04);
			fingerprint_ast(buf, condition);
			if let Some(g) = guard {
				fingerprint_ast(buf, g);
			}
			write_let_value(buf, result);
		}
		AstMatchArm::Else {
			result,
		} => {
			buf.write_u8(0x05);
			write_let_value(buf, result);
		}
	}
}

pub(crate) fn write_optional_returning(buf: &mut FingerprintBuffer, returning: &Option<Vec<Ast<'_>>>) {
	match returning {
		Some(nodes) => {
			buf.write_u8(1);
			fingerprint_ast_slice(buf, nodes);
		}
		None => buf.write_u8(0),
	}
}

pub(crate) fn write_column_defs(buf: &mut FingerprintBuffer, columns: &[AstColumnToCreate<'_>]) {
	buf.write_u16(columns.len() as u16);
	for col in columns {
		buf.write_str(col.name.text());
		write_ast_type(buf, &col.ty);
	}
}

pub(crate) fn write_ast_type(buf: &mut FingerprintBuffer, ty: &AstType<'_>) {
	match ty {
		AstType::Unconstrained(frag) => {
			buf.write_u8(0x01);
			buf.write_str(frag.text());
		}
		AstType::Constrained {
			name,
			..
		} => {
			buf.write_u8(0x02);
			buf.write_str(name.text());
		}
		AstType::Optional(inner) => {
			buf.write_u8(0x03);
			write_ast_type(buf, inner);
		}
		AstType::Qualified {
			namespace,
			name,
		} => {
			buf.write_u8(0x04);
			buf.write_str(namespace.text());
			buf.write_str(name.text());
		}
	}
}

pub(crate) fn write_variants(buf: &mut FingerprintBuffer, variants: &[AstVariant<'_>]) {
	buf.write_u16(variants.len() as u16);
	for v in variants {
		buf.write_str(v.name.text());
		write_column_defs(buf, &v.columns);
	}
}

pub(crate) fn write_operator_with(buf: &mut FingerprintBuffer, with: &Option<AstOperatorWith<'_>>) {
	if let Some(with) = with {
		write_operator_with_entries(buf, &with.entries);
	}
}

pub(crate) fn write_operator_with_entries(buf: &mut FingerprintBuffer, entries: &[AstOperatorWithEntry<'_>]) {
	for entry in entries {
		buf.write_str(entry.key.fragment().text());
		match &entry.value {
			Some(AstOperatorWithValue::Literal(token)) => buf.write_u8(match token.kind {
				TokenKind::Literal(Literal::Number) => tag::LIT_NUMBER,
				TokenKind::Literal(Literal::Text) => tag::LIT_TEXT,
				TokenKind::Literal(Literal::True | Literal::False) => tag::LIT_BOOLEAN,
				TokenKind::Literal(Literal::Temporal) => tag::LIT_TEMPORAL,
				TokenKind::Literal(Literal::Duration) => tag::LIT_DURATION,
				_ => tag::LIT_NONE,
			}),
			Some(AstOperatorWithValue::Word(token)) => {
				buf.write_u8(tag::IDENTIFIER);
				buf.write_str(token.fragment.text());
			}
			Some(AstOperatorWithValue::Block(entries)) => write_operator_with_entries(buf, entries),
			None => {}
		}
	}
}
