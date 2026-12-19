// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::ast::create_object::AstCreateTest;
use reifydb_value::error::ValueError;

use crate::plan::logical::{Compiler, LogicalPlan, create::node::CreateTestNode};

impl Compiler {
	pub(crate) fn compile_create_test<'bump>(
		&self,
		ast: AstCreateTest<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::CreateTest(CreateTestNode {
			test: ast.name,
			cases: ast.cases,
			body_source: ast.body_source,
		}))
	}
}
