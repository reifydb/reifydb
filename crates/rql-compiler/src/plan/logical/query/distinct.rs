// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::{
	ast::ast::{Ast, query::AstDistinct},
	print::error::PrintError,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{Compiler, DistinctNode, LogicalPlan};

impl Compiler {
	pub(crate) fn compile_distinct(&self, ast: AstDistinct) -> Result<LogicalPlan, ValueError> {
		let with = Self::compile_distinct_with(ast.with.as_ref())?;
		Ok(LogicalPlan::Distinct(DistinctNode {
			columns: ast.columns,
			with,
		}))
	}
}

impl DistinctNode {
	pub(crate) fn ast(&self) -> Result<Ast, PrintError> {
		Ok(Ast::Distinct(AstDistinct {
			token: Fragment::internal("distinct"),
			columns: self.columns.clone(),
			with: None,
		}))
	}
}
