// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{ExtendNode, LogicalPlan};
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstExtend},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{Compiler, reserved::reject_reserved_output_names};

impl Compiler {
	pub(crate) fn compile_extend(&self, ast: AstExtend) -> Result<LogicalPlan, ValueError> {
		let extend = ast
			.nodes
			.into_iter()
			.map(ExpressionCompiler::compile_projection)
			.collect::<Result<Vec<_>, ValueError>>()?;
		reject_reserved_output_names(&extend)?;
		Ok(LogicalPlan::Extend(ExtendNode {
			extend,
		}))
	}
}

pub(crate) fn extend_ast(node: &ExtendNode) -> Result<Ast, PrintError> {
	Ok(Ast::Extend(AstExtend {
		token: Fragment::internal("extend"),
		nodes: node.extend.iter().map(to_syntax).collect::<Result<_, _>>()?,
	}))
}
