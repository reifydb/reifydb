// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{LogicalPlan, create::CreateSourceNode};
use reifydb_rql_syntax::ast::ast::create::AstCreateSource;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_source(&self, ast: AstCreateSource) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateSource(CreateSourceNode {
			name: ast.name,
			connector: ast.connector.to_owned(),
			config: ast.config,
			target: ast.target,
		}))
	}
}
