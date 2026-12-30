// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{LogicalPlan, create::CreateEventNode};
use reifydb_rql_syntax::ast::ast::handler::AstCreateEvent;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_event(&self, ast: AstCreateEvent) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateEvent(CreateEventNode {
			name: ast.name,
			variants: ast.variants,
		}))
	}
}
