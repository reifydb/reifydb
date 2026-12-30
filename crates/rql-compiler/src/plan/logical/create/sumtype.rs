// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{LogicalPlan, create::CreateSumTypeNode};
use reifydb_rql_syntax::ast::ast::create_object::AstCreateSumType;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_sumtype(&self, ast: AstCreateSumType) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateSumType(CreateSumTypeNode {
			name: ast.name,
			if_not_exists: ast.if_not_exists,
			variants: ast.variants,
		}))
	}
}
