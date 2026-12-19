// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::ast::query::AstGate;
use reifydb_value::error::ValueError;

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{Compiler, GateNode, LogicalPlan},
};

impl Compiler {
	pub(crate) fn compile_gate(&self, ast: AstGate) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::Gate(GateNode {
			condition: ExpressionCompiler::compile(*ast.node)?,
			rql: ast.rql.to_string(),
		}))
	}
}
