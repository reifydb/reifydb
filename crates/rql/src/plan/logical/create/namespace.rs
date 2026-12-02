// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::ast::ast::create_object::{AstCreateNamespace, AstCreateRemoteNamespace};
use reifydb_value::error::ValueError;

use crate::plan::logical::{
	Compiler, LogicalPlan,
	create::node::{CreateNamespaceNode, CreateRemoteNamespaceNode},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_namespace(
		&self,
		ast: AstCreateNamespace<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::CreateNamespace(CreateNamespaceNode {
			segments: ast.namespace.segments,
			if_not_exists: ast.if_not_exists,
		}))
	}

	pub(crate) fn compile_create_remote_namespace(
		&self,
		ast: AstCreateRemoteNamespace<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::CreateRemoteNamespace(CreateRemoteNamespaceNode {
			segments: ast.namespace.segments,
			if_not_exists: ast.if_not_exists,
			grpc: ast.grpc,
			token: ast.token_value,
		}))
	}
}
