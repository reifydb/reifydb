// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::syntax::to_syntax;
use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstFilter},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	expression::ExpressionCompiler,
	plan::logical::{Compiler, FilterNode, LogicalPlan},
};

impl Compiler {
	pub(crate) fn compile_filter(&self, ast: AstFilter) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::Filter(FilterNode {
			condition: ExpressionCompiler::compile(*ast.node)?,
		}))
	}
}

impl FilterNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Filter(AstFilter {
			token: Fragment::internal("filter"),
			node: Box::new(to_syntax(&self.condition)?),
		}))
	}
}
