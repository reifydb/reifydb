// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{ChangesNode, LogicalPlan};
use reifydb_rql_syntax::ast::ast::query::AstChanges;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_changes(&self, ast: AstChanges) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::Changes(ChangesNode {
			with: Self::compile_changes_with(&ast.token, ast.with.as_ref())?,
			fragment: ast.token.to_owned(),
		}))
	}
}
