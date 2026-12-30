// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod remote_namespace;
pub mod sequence;
pub mod table;

use reifydb_rql_plan::logical::{
	LogicalPlan,
	security::{AlterIdentityNode, AlterPolicyNode},
};
use reifydb_rql_syntax::ast::ast::alter::AstAlter;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_alter(&self, ast: AstAlter, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		match ast {
			AstAlter::Sequence(node) => self.compile_alter_sequence(node),
			AstAlter::Policy(node) => Ok(LogicalPlan::AlterPolicy(AlterPolicyNode {
				target_type: node.target_type,
				name: node.name.to_owned(),
				action: node.action,
			})),
			AstAlter::AuthenticationMethod(node) => self.compile_alter_authentication_method(node),
			AstAlter::Table(node) => self.compile_alter_table(node, tx),
			AstAlter::RemoteNamespace(node) => self.compile_alter_remote_namespace(node),
			AstAlter::Identity(node) => Ok(LogicalPlan::AlterIdentity(AlterIdentityNode {
				name: node.name.to_owned(),
				entries: node.entries,
			})),
		}
	}
}
