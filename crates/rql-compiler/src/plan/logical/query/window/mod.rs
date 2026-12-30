// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::Expression;
use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{LogicalPlan, WindowNode};
use reifydb_rql_syntax::ast::ast::{Ast, query::AstWindow};
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, reserved::reject_reserved_output_names};

impl Compiler {
	pub(crate) fn compile_window(&self, ast: AstWindow) -> Result<LogicalPlan, ValueError> {
		let fragment = ast.token.to_owned();

		let group_by = Self::compile_expressions(ast.group_by)?;
		let aggregations = Self::compile_expressions(ast.aggregations)?;
		reject_reserved_output_names(&group_by)?;
		reject_reserved_output_names(&aggregations)?;
		let with = Self::compile_window_with(ast.kind, ast.with.as_ref(), fragment.clone())?;

		Ok(LogicalPlan::Window(WindowNode {
			group_by,
			aggregations,
			with,
			fragment,
		}))
	}

	fn compile_expressions(asts: Vec<Ast>) -> Result<Vec<Expression>, ValueError> {
		let mut expressions = Vec::new();
		for ast in asts {
			expressions.push(ExpressionCompiler::compile_projection(ast)?);
		}
		Ok(expressions)
	}
}
