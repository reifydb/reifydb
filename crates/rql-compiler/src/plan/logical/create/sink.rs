// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{LogicalPlan, create::CreateSinkNode};
use reifydb_rql_syntax::ast::ast::create::AstCreateSink;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_sink(&self, ast: AstCreateSink) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateSink(CreateSinkNode {
			name: ast.name,
			source: ast.source,
			connector: ast.connector.to_owned(),
			config: ast.config,
		}))
	}
}
