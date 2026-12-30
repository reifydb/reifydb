// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{FilterNode, LogicalPlan};
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstFilter},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_filter(&self, ast: AstFilter) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::Filter(FilterNode {
			condition: ExpressionCompiler::compile(*ast.node)?,
		}))
	}
}

pub(crate) fn filter_ast(node: &FilterNode) -> Result<Ast, PrintError> {
	Ok(Ast::Filter(AstFilter {
		token: Fragment::internal("filter"),
		node: Box::new(to_syntax(&node.condition)?),
	}))
}
