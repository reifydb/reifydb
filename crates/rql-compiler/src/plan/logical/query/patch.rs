// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{LogicalPlan, PatchNode};
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstPatch},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{Compiler, reserved::reject_reserved_output_names};

impl Compiler {
	pub(crate) fn compile_patch(&self, ast: AstPatch) -> Result<LogicalPlan, ValueError> {
		let assignments = ast
			.assignments
			.into_iter()
			.map(ExpressionCompiler::compile_projection)
			.collect::<Result<Vec<_>, ValueError>>()?;
		reject_reserved_output_names(&assignments)?;
		Ok(LogicalPlan::Patch(PatchNode {
			assignments,
		}))
	}
}

pub(crate) fn patch_ast(node: &PatchNode) -> Result<Ast, PrintError> {
	Ok(Ast::Patch(AstPatch {
		token: Fragment::internal("patch"),
		assignments: node.assignments.iter().map(to_syntax).collect::<Result<_, _>>()?,
	}))
}
