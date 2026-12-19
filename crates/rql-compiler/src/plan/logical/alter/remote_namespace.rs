// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::ast::alter::AstAlterRemoteNamespace;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{Compiler, LogicalPlan};

#[derive(Debug)]
pub struct AlterRemoteNamespaceNode {
	pub namespace: Vec<Fragment>,
	pub grpc: Fragment,
}

impl Compiler {
	pub(crate) fn compile_alter_remote_namespace<'bump>(
		&self,
		ast: AstAlterRemoteNamespace<'bump>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		Ok(LogicalPlan::AlterRemoteNamespace(AlterRemoteNamespaceNode {
			namespace: ast.namespace.segments.into_iter().map(|f| f.to_owned()).collect(),
			grpc: ast.grpc.to_owned(),
		}))
	}
}
