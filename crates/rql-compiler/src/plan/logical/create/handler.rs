// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::procedure::RunAs;
use reifydb_rql_plan::logical::{LogicalPlan, create::CreateProcedureNode};
use reifydb_rql_syntax::ast::{ast::handler::AstCreateHandler, identifier::MaybeQualifiedProcedureIdentifier};
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_handler(&self, ast: AstCreateHandler) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateProcedure(CreateProcedureNode {
			procedure: MaybeQualifiedProcedureIdentifier {
				namespace: ast.name.namespace,
				name: ast.name.name,
			},
			params: vec![],
			body_source: ast.body_source,
			on_event: Some(ast.on_event),
			on_variant: Some(ast.on_variant.to_owned()),
			is_test: false,
			run_as: RunAs::Caller,
		}))
	}
}
