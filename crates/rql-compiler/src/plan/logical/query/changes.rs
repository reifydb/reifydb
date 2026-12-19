// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::ast::query::AstChanges;
use reifydb_value::error::ValueError;

use crate::plan::logical::{ChangesNode, Compiler, LogicalPlan};

impl Compiler {
	pub(crate) fn compile_changes<'bump>(&self, ast: AstChanges<'bump>) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::Changes(ChangesNode {
			with: Self::compile_changes_with(&ast.token, ast.with.as_ref())?,
			fragment: ast.token.fragment.to_owned(),
		}))
	}
}
