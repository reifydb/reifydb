// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod alter;
mod create;
mod drop;
mod query;
mod run_tests;
mod write;

use reifydb_core::common::JoinType;
use reifydb_rql_frontend::ast::ast::{control::*, expression::*, query::*, *};

use crate::fingerprint::walk::{
	alter::fingerprint_alter,
	create::fingerprint_create,
	drop::fingerprint_drop,
	query::{fingerprint_append, fingerprint_from, fingerprint_join},
	run_tests::fingerprint_run_tests,
	write::{
		write_block, write_column_id, write_function_id, write_infix_op, write_match_arm, write_operator_with,
		write_optional_returning, write_statement, write_unresolved_id, write_using_clause,
	},
};

pub(crate) struct FingerprintBuffer(Vec<u8>);

impl FingerprintBuffer {
	pub fn new() -> Self {
		Self(Vec::with_capacity(256))
	}

	#[inline]
	pub fn write_u8(&mut self, v: u8) {
		self.0.push(v);
	}

	#[inline]
	fn write_u16(&mut self, v: u16) {
		self.0.extend_from_slice(&v.to_le_bytes());
	}

	#[inline]
	fn write_str(&mut self, s: &str) {
		self.write_u16(s.len() as u16);
		self.0.extend_from_slice(s.as_bytes());
	}

	pub fn as_bytes(&self) -> &[u8] {
		&self.0
	}
}

mod tag;

pub(crate) fn fingerprint_ast(buf: &mut FingerprintBuffer, ast: &Ast<'_>) {
	match ast {
		Ast::Literal(lit) => match lit {
			AstLiteral::Number(_) => buf.write_u8(tag::LIT_NUMBER),
			AstLiteral::Text(_) => buf.write_u8(tag::LIT_TEXT),
			AstLiteral::Boolean(_) => buf.write_u8(tag::LIT_BOOLEAN),
			AstLiteral::Temporal(_) => buf.write_u8(tag::LIT_TEMPORAL),
			AstLiteral::Duration(_) => buf.write_u8(tag::LIT_DURATION),
			AstLiteral::None(_) => buf.write_u8(tag::LIT_NONE),
		},

		Ast::Identifier(ident) => {
			buf.write_u8(tag::IDENTIFIER);
			buf.write_str(ident.text());
		}
		Ast::Variable(var) => {
			buf.write_u8(tag::VARIABLE);
			buf.write_str(var.name());
		}
		Ast::Wildcard(_) => buf.write_u8(tag::WILDCARD),
		Ast::Rownum(_) => buf.write_u8(tag::ROWNUM),
		Ast::SystemColumn(node) => {
			buf.write_u8(tag::SYSTEM_COLUMN);
			buf.write_str(node.token.fragment.text());
		}
		Ast::Environment(_) => buf.write_u8(tag::ENVIRONMENT),
		Ast::Nop => buf.write_u8(tag::NOP),

		Ast::Infix(node) => {
			buf.write_u8(tag::INFIX);
			write_infix_op(buf, &node.operator);
			fingerprint_ast(buf, &node.left);
			fingerprint_ast(buf, &node.right);
		}
		Ast::Prefix(node) => {
			buf.write_u8(tag::PREFIX);
			match &node.operator {
				AstPrefixOperator::Plus(_) => buf.write_u8(tag::OP_PREFIX_PLUS),
				AstPrefixOperator::Negate(_) => buf.write_u8(tag::OP_PREFIX_NEGATE),
				AstPrefixOperator::Not(_) => buf.write_u8(tag::OP_PREFIX_NOT),
			}
			fingerprint_ast(buf, &node.node);
		}
		Ast::Between(node) => {
			buf.write_u8(tag::BETWEEN);
			fingerprint_ast(buf, &node.value);
			fingerprint_ast(buf, &node.lower);
			fingerprint_ast(buf, &node.upper);
		}

		Ast::Filter(node) => {
			buf.write_u8(tag::FILTER);
			fingerprint_ast(buf, &node.node);
		}
		Ast::Map(node) => {
			buf.write_u8(tag::MAP);
			fingerprint_ast_slice(buf, &node.nodes);
		}
		Ast::Sort(node) => {
			buf.write_u8(tag::SORT);
			for col in &node.columns {
				write_column_id(buf, col);
			}
			for dir in &node.directions {
				match dir {
					Some(frag) => buf.write_str(frag.text()),
					None => buf.write_u8(0),
				}
			}
		}
		Ast::Take(node) => {
			buf.write_u8(tag::TAKE);
			match &node.take {
				AstTakeValue::Literal(_) => buf.write_u8(tag::TAKE_LITERAL),
				AstTakeValue::Variable(t) => {
					buf.write_u8(tag::TAKE_VARIABLE);
					buf.write_str(t.value());
				}
			}
		}
		Ast::Skip(node) => {
			buf.write_u8(tag::SKIP);
			match &node.skip {
				AstTakeValue::Literal(_) => buf.write_u8(tag::SKIP_LITERAL),
				AstTakeValue::Variable(t) => {
					buf.write_u8(tag::SKIP_VARIABLE);
					buf.write_str(t.value());
				}
			}
		}
		Ast::Changes(node) => {
			buf.write_u8(tag::CHANGES);
			write_operator_with(buf, &node.with);
		}
		Ast::Distinct(node) => {
			buf.write_u8(tag::DISTINCT);
			for col in &node.columns {
				write_column_id(buf, col);
			}
			write_operator_with(buf, &node.with);
		}
		Ast::From(node) => fingerprint_from(buf, node),
		Ast::Aggregate(node) => {
			buf.write_u8(tag::AGGREGATE);
			fingerprint_ast_slice(buf, &node.by);
			fingerprint_ast_slice(buf, &node.map);
			write_operator_with(buf, &node.with);
		}
		Ast::Gate(node) => {
			buf.write_u8(tag::GATE);
			fingerprint_ast(buf, &node.node);
		}
		Ast::Extend(node) => {
			buf.write_u8(tag::EXTEND);
			fingerprint_ast_slice(buf, &node.nodes);
		}
		Ast::Patch(node) => {
			buf.write_u8(tag::PATCH);
			fingerprint_ast_slice(buf, &node.assignments);
		}
		Ast::Window(node) => {
			buf.write_u8(tag::WINDOW);
			buf.write_u8(node.kind as u8);
			write_operator_with(buf, &node.with);
			fingerprint_ast_slice(buf, &node.aggregations);
			fingerprint_ast_slice(buf, &node.group_by);
		}
		Ast::Apply(node) => {
			buf.write_u8(tag::APPLY);
			buf.write_str(node.operator.text());
			fingerprint_ast_slice(buf, &node.params);
			write_operator_with(buf, &node.with);
		}

		Ast::List(node) => {
			buf.write_u8(tag::LIST);
			fingerprint_ast_slice(buf, &node.nodes);
		}
		Ast::Inline(node) => {
			buf.write_u8(tag::INLINE);
			for kv in &node.keyed_values {
				buf.write_str(kv.key.text());
				fingerprint_ast(buf, &kv.value);
			}
		}
		Ast::Tuple(node) => {
			buf.write_u8(tag::TUPLE);
			fingerprint_ast_slice(buf, &node.nodes);
		}
		Ast::Block(node) => {
			buf.write_u8(tag::BLOCK);
			for stmt in &node.statements {
				write_statement(buf, stmt);
			}
		}
		Ast::SubQuery(node) => {
			buf.write_u8(tag::SUBQUERY);
			write_statement(buf, &node.statement);
		}

		Ast::Insert(node) => {
			buf.write_u8(tag::INSERT);
			write_unresolved_id(buf, &node.target);
			fingerprint_ast(buf, &node.source);
			write_optional_returning(buf, &node.returning);
		}
		Ast::Update(node) => {
			buf.write_u8(tag::UPDATE);
			write_unresolved_id(buf, &node.target);
			fingerprint_ast_slice(buf, &node.assignments);
			fingerprint_ast(buf, &node.filter);
			if let Some(take) = &node.take {
				fingerprint_ast(buf, take);
			}
			write_optional_returning(buf, &node.returning);
		}
		Ast::Delete(node) => {
			buf.write_u8(tag::DELETE);
			write_unresolved_id(buf, &node.target);
			fingerprint_ast(buf, &node.filter);
			if let Some(take) = &node.take {
				fingerprint_ast(buf, take);
			}
			write_optional_returning(buf, &node.returning);
		}
		Ast::Append(node) => fingerprint_append(buf, node),
		Ast::Join(node) => fingerprint_join(buf, node),
		Ast::Lookup(node) => {
			buf.write_u8(match node.join_type {
				JoinType::Inner => tag::LOOKUP_INNER,
				JoinType::Left => tag::LOOKUP_LEFT,
			});
			buf.write_str(node.alias.text());
			write_statement(buf, &node.subquery.statement);
			write_using_clause(buf, &node.using_clause);
			write_operator_with(buf, &node.with);
		}

		Ast::If(node) => {
			buf.write_u8(tag::IF);
			fingerprint_ast(buf, &node.condition);
			write_block(buf, &node.then_block);
			for else_if in &node.else_ifs {
				fingerprint_ast(buf, &else_if.condition);
				write_block(buf, &else_if.then_block);
			}
			if let Some(else_block) = &node.else_block {
				write_block(buf, else_block);
			}
		}
		Ast::For(node) => {
			buf.write_u8(tag::FOR);
			buf.write_str(node.variable.name());
			match &node.iterable {
				LetValue::Expression(expr) => fingerprint_ast(buf, expr),
				LetValue::Statement(stmt) => write_statement(buf, stmt),
			}
			write_block(buf, &node.body);
		}
		Ast::While(node) => {
			buf.write_u8(tag::WHILE);
			fingerprint_ast(buf, &node.condition);
			write_block(buf, &node.body);
		}
		Ast::Loop(node) => {
			buf.write_u8(tag::LOOP);
			write_block(buf, &node.body);
		}
		Ast::Let(node) => {
			buf.write_u8(tag::LET);
			buf.write_str(node.name.text());
			match &node.value {
				LetValue::Expression(expr) => fingerprint_ast(buf, expr),
				LetValue::Statement(stmt) => write_statement(buf, stmt),
			}
		}
		Ast::Assign(node) => {
			buf.write_u8(tag::ASSIGN);
			buf.write_str(node.variable.name());
			match &node.value {
				LetValue::Expression(expr) => fingerprint_ast(buf, expr),
				LetValue::Statement(stmt) => write_statement(buf, stmt),
			}
		}
		Ast::Break(_) => buf.write_u8(tag::BREAK),
		Ast::Continue(_) => buf.write_u8(tag::CONTINUE),
		Ast::Return(node) => {
			buf.write_u8(tag::RETURN);
			match &node.value {
				Some(LetValue::Expression(expr)) => fingerprint_ast(buf, expr),
				Some(LetValue::Statement(stmt)) => write_statement(buf, stmt),
				None => {}
			}
		}
		Ast::Match(node) => {
			buf.write_u8(tag::MATCH);
			if let Some(subject) = &node.subject {
				fingerprint_ast(buf, subject);
			}
			for arm in &node.arms {
				write_match_arm(buf, arm);
			}
		}

		Ast::Call(node) => {
			buf.write_u8(tag::CALL);
			write_function_id(buf, &node.function);
			fingerprint_ast_slice(buf, &node.arguments.nodes);
		}
		Ast::CallFunction(node) => {
			buf.write_u8(tag::CALL_FUNCTION);
			write_function_id(buf, &node.function);
			fingerprint_ast_slice(buf, &node.arguments.nodes);
		}
		Ast::Cast(node) => {
			buf.write_u8(tag::CAST);
			buf.write_u16(2);
			fingerprint_ast(buf, &node.expression);
			buf.write_u8(tag::IDENTIFIER);
			buf.write_str(node.ty.name_fragment().text());
		}
		Ast::Closure(node) => {
			buf.write_u8(tag::CLOSURE);
			for param in &node.parameters {
				buf.write_str(param.variable.name());
			}
			write_block(buf, &node.body);
		}
		Ast::DefFunction(node) => {
			buf.write_u8(tag::DEF_FUNCTION);
			buf.write_str(node.name.text());
			for param in &node.parameters {
				buf.write_str(param.variable.name());
			}
			write_block(buf, &node.body);
		}
		Ast::Generator(node) => {
			buf.write_u8(tag::GENERATOR);
			buf.write_str(node.name.text());
			fingerprint_ast_slice(buf, &node.nodes);
		}
		Ast::StatementExpression(node) => {
			buf.write_u8(tag::STATEMENT_EXPR);
			fingerprint_ast(buf, &node.expression);
		}

		Ast::Create(node) => fingerprint_create(buf, node),
		Ast::Alter(node) => fingerprint_alter(buf, node),
		Ast::Drop(node) => fingerprint_drop(buf, node),
		Ast::Describe(AstDescribe::Query {
			node,
			..
		}) => {
			buf.write_u8(tag::DESCRIBE);
			fingerprint_ast(buf, node);
		}
		Ast::Grant(node) => {
			buf.write_u8(tag::GRANT);
			buf.write_str(node.role.text());
			buf.write_str(node.user.text());
		}
		Ast::Revoke(node) => {
			buf.write_u8(tag::REVOKE);
			buf.write_str(node.role.text());
			buf.write_str(node.user.text());
		}
		Ast::Identity(_) => buf.write_u8(tag::IDENTITY),
		Ast::Require(node) => {
			buf.write_u8(tag::REQUIRE);
			fingerprint_ast(buf, &node.body);
		}
		Ast::Migrate(node) => {
			buf.write_u8(tag::MIGRATE);
			if let Some(target) = &node.target {
				buf.write_str(target);
			}
		}
		Ast::RollbackMigration(node) => {
			buf.write_u8(tag::ROLLBACK_MIGRATION);
			if let Some(target) = &node.target {
				buf.write_str(target);
			}
		}
		Ast::RunTests(node) => fingerprint_run_tests(buf, node),
		Ast::Assert(node) => {
			buf.write_u8(tag::ASSERT);
			if let Some(n) = &node.node {
				fingerprint_ast(buf, n);
			}
		}
		Ast::Dispatch(node) => {
			buf.write_u8(tag::DISPATCH);
			buf.write_str(node.variant.text());
			for (name, val) in &node.fields {
				buf.write_str(name.text());
				fingerprint_ast(buf, val);
			}
		}
	}
}

pub(crate) fn fingerprint_ast_slice(buf: &mut FingerprintBuffer, nodes: &[Ast<'_>]) {
	buf.write_u16(nodes.len() as u16);
	for node in nodes {
		fingerprint_ast(buf, node);
	}
}
