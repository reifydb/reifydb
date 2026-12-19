// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::ast::create_object::{AstCreateNamespace, AstCreateRemoteNamespace};
use reifydb_value::error::ValueError;

use crate::plan::logical::{
	Compiler, LogicalPlan,
	create::node::{CreateNamespaceNode, CreateRemoteNamespaceNode},
};

impl Compiler {
	pub(crate) fn compile_create_namespace<'bump>(
		&self,
		ast: AstCreateNamespace<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::CreateNamespace(CreateNamespaceNode {
			segments: ast.namespace.segments.into_iter().map(|f| f.to_owned()).collect(),
			if_not_exists: ast.if_not_exists,
		}))
	}

	pub(crate) fn compile_create_remote_namespace<'bump>(
		&self,
		ast: AstCreateRemoteNamespace<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::CreateRemoteNamespace(CreateRemoteNamespaceNode {
			segments: ast.namespace.segments.into_iter().map(|f| f.to_owned()).collect(),
			if_not_exists: ast.if_not_exists,
			grpc: ast.grpc.to_owned(),
			token: ast.token_value.map(|f| f.to_owned()),
		}))
	}
}
