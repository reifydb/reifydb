// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::syntax::to_syntax;
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstGate},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{Compiler, GateNode, LogicalPlan},
};

impl Compiler {
	pub(crate) fn compile_gate(&self, ast: AstGate) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::Gate(GateNode {
			condition: ExpressionCompiler::compile(*ast.node)?,
		}))
	}
}

impl GateNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Gate(AstGate {
			token: Fragment::internal("gate"),
			node: Box::new(to_syntax(&self.condition)?),
		}))
	}
}
