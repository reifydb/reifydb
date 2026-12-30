// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{LogicalPlan, create::CreateTestNode};
use reifydb_rql_syntax::ast::ast::create_object::AstCreateTest;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_test(&self, ast: AstCreateTest) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateTest(CreateTestNode {
			test: ast.name,
			cases: ast.cases,
			body_source: ast.body_source,
		}))
	}
}
