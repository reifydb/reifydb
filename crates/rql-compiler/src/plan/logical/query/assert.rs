// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{AssertBlockNode, AssertNode, LogicalPlan};
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstAssert},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_assert(&self, ast: AstAssert) -> Result<LogicalPlan, ValueError> {
		let message = ast.message.map(|message| message.text().to_string());

		if let Some(body) = ast.body {
			return Ok(LogicalPlan::AssertBlock(AssertBlockNode {
				rql: body,
				expect_error: ast.expect_error,
				message,
			}));
		}

		Ok(LogicalPlan::Assert(AssertNode {
			condition: ExpressionCompiler::compile(*(ast.node.unwrap()))?,
			message,
		}))
	}
}

pub(crate) fn assert_ast(node: &AssertNode) -> Result<Ast, PrintError> {
	Ok(Ast::Assert(AstAssert {
		token: Fragment::internal("assert"),
		node: Some(Box::new(to_syntax(&node.condition)?)),
		body: None,
		expect_error: false,
		message: node.message.as_ref().map(Fragment::internal),
	}))
}
