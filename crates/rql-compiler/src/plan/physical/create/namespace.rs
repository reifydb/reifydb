// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::{logical, nodes::create::CreateRemoteNamespaceNode, physical::PhysicalPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::physical::{Compiler, CreateNamespaceNode};

impl Compiler {
	pub(crate) fn compile_create_namespace(
		&mut self,
		_rx: &mut Transaction<'_>,
		create: logical::create::CreateNamespaceNode,
	) -> Result<PhysicalPlan, ValueError> {
		Ok(PhysicalPlan::CreateNamespace(CreateNamespaceNode {
			segments: create.segments.iter().map(|s| s.to_owned()).collect(),
			if_not_exists: create.if_not_exists,
		}))
	}

	pub(crate) fn compile_create_remote_namespace(
		&mut self,
		_rx: &mut Transaction<'_>,
		create: logical::create::CreateRemoteNamespaceNode,
	) -> Result<PhysicalPlan, ValueError> {
		Ok(PhysicalPlan::CreateRemoteNamespace(CreateRemoteNamespaceNode {
			segments: create.segments.iter().map(|s| s.to_owned()).collect(),
			if_not_exists: create.if_not_exists,
			grpc: create.grpc.to_owned(),
			token: create.token.as_ref().map(|t| t.to_owned()),
		}))
	}
}
