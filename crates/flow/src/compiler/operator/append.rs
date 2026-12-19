// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{flow::operator::OperatorDef, interface::catalog::flow::OperatorId};
use reifydb_rql_compiler::{nodes::AppendQueryNode, query::QueryPlan};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::compiler::{CompileOperator, FlowCompiler};

pub(crate) struct AppendCompiler {
	pub left: Box<QueryPlan>,
	pub right: Box<QueryPlan>,
}

impl From<AppendQueryNode> for AppendCompiler {
	fn from(node: AppendQueryNode) -> Self {
		Self {
			left: node.left,
			right: node.right,
		}
	}
}

impl CompileOperator for AppendCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let left_node = compiler.compile_plan(txn, *self.left)?;
		let right_node = compiler.compile_plan(txn, *self.right)?;

		let node_id = compiler.add_node(txn, OperatorDef::Append {})?;

		compiler.add_edge(txn, &left_node, &node_id)?;
		compiler.add_edge(txn, &right_node, &node_id)?;

		Ok(node_id)
	}
}
