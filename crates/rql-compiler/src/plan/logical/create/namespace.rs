// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{
	LogicalPlan,
	create::{CreateNamespaceNode, CreateRemoteNamespaceNode},
};
use reifydb_rql_syntax::ast::ast::create_object::{AstCreateNamespace, AstCreateRemoteNamespace};
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_create_namespace(&self, ast: AstCreateNamespace) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateNamespace(CreateNamespaceNode {
			segments: ast.namespace.segments.into_iter().map(|f| f.to_owned()).collect(),
			if_not_exists: ast.if_not_exists,
		}))
	}

	pub(crate) fn compile_create_remote_namespace(
		&self,
		ast: AstCreateRemoteNamespace,
	) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateRemoteNamespace(CreateRemoteNamespaceNode {
			segments: ast.namespace.segments.into_iter().map(|f| f.to_owned()).collect(),
			if_not_exists: ast.if_not_exists,
			grpc: ast.grpc.to_owned(),
			token: ast.token_value.map(|f| f.to_owned()),
		}))
	}
}
