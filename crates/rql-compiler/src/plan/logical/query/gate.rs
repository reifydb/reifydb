// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression_compile::expression::ExpressionCompiler;
use reifydb_rql_plan::logical::{GateNode, LogicalPlan};
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstGate},
	print::{error::PrintError, expression::to_syntax},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_gate(&self, ast: AstGate) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::Gate(GateNode {
			condition: ExpressionCompiler::compile(*ast.node)?,
		}))
	}
}

pub(crate) fn gate_ast(node: &GateNode) -> Result<Ast, PrintError> {
	Ok(Ast::Gate(AstGate {
		token: Fragment::internal("gate"),
		node: Box::new(to_syntax(&node.condition)?),
	}))
}
