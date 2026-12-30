// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{LogicalPlan, create::CreateBindingNode};
use reifydb_rql_syntax::ast::ast::create::AstCreateBinding;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_binding(&self, ast: AstCreateBinding) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateBinding(CreateBindingNode {
			name: ast.name,
			procedure: ast.procedure,
			protocol: ast.protocol,
		}))
	}
}
