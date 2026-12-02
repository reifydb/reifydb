// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::ast::query::AstAssert,
	bump::BumpBox,
	token::token::{Literal, TokenKind},
};
use reifydb_value::error::ValueError;

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{AssertBlockNode, AssertNode, Compiler, LogicalPlan},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_assert(&self, ast: AstAssert<'bump>) -> Result<LogicalPlan<'bump>, ValueError> {
		let message = ast.message.and_then(|tok| {
			if matches!(tok.kind, TokenKind::Literal(Literal::Text)) {
				Some(tok.fragment.text().to_string())
			} else {
				None
			}
		});

		if let Some(body) = ast.body {
			return Ok(LogicalPlan::AssertBlock(AssertBlockNode {
				rql: body,
				expect_error: ast.expect_error,
				message,
			}));
		}

		Ok(LogicalPlan::Assert(AssertNode {
			condition: ExpressionCompiler::compile(BumpBox::into_inner(ast.node.unwrap()))?,
			message,
			rql: ast.rql.to_string(),
		}))
	}
}
