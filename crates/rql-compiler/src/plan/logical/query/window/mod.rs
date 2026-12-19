// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::operator_with::WindowWith;
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::ast::ast::{Ast, query::AstWindow};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{Compiler, LogicalPlan, reserved::reject_reserved_output_names},
};

#[derive(Debug, Clone)]
pub struct WindowNode {
	pub group_by: Vec<Expression>,
	pub aggregations: Vec<Expression>,
	pub with: WindowWith,
	pub fragment: Fragment,
	pub rql: String,
}

impl Compiler {
	pub(crate) fn compile_window<'bump>(&self, ast: AstWindow<'bump>) -> Result<LogicalPlan<'bump>, ValueError> {
		let rql = ast.rql.to_string();
		let fragment = ast.token.fragment.to_owned();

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
			rql,
		}))
	}

	fn compile_expressions<'bump>(asts: Vec<Ast<'bump>>) -> Result<Vec<Expression>, ValueError> {
		let mut expressions = Vec::new();
		for ast in asts {
			expressions.push(ExpressionCompiler::compile(ast)?);
		}
		Ok(expressions)
	}
}
