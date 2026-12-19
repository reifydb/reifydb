// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::nodes::create::CreateRemoteNamespaceNode;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::{
	logical,
	physical::{Compiler, CreateNamespaceNode, PhysicalPlan},
};

impl Compiler {
	pub(crate) fn compile_create_namespace<'bump>(
		&mut self,
		_rx: &mut Transaction<'_>,
		create: logical::create::node::CreateNamespaceNode,
	) -> Result<PhysicalPlan, ValueError> {
		Ok(PhysicalPlan::CreateNamespace(CreateNamespaceNode {
			segments: create.segments.iter().map(|s| s.to_owned()).collect(),
			if_not_exists: create.if_not_exists,
		}))
	}

	pub(crate) fn compile_create_remote_namespace<'bump>(
		&mut self,
		_rx: &mut Transaction<'_>,
		create: logical::create::node::CreateRemoteNamespaceNode,
	) -> Result<PhysicalPlan, ValueError> {
		Ok(PhysicalPlan::CreateRemoteNamespace(CreateRemoteNamespaceNode {
			segments: create.segments.iter().map(|s| s.to_owned()).collect(),
			if_not_exists: create.if_not_exists,
			grpc: create.grpc.to_owned(),
			token: create.token.as_ref().map(|t| t.to_owned()),
		}))
	}
}
