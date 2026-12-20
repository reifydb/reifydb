// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::syntax::to_syntax;
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstAssert},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{AssertBlockNode, AssertNode, Compiler, LogicalPlan},
};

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

impl AssertNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Assert(AstAssert {
			token: Fragment::internal("assert"),
			node: Some(Box::new(to_syntax(&self.condition)?)),
			body: None,
			expect_error: false,
			message: self.message.as_ref().map(Fragment::internal),
		}))
	}
}
