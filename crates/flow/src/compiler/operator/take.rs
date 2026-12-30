// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{flow::operator::OperatorDef, interface::catalog::flow::OperatorId};
use reifydb_rql_plan::{
	nodes::{TakeLimit, TakeNode},
	query::QueryPlan,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	compiler::{CompileOperator, FlowCompiler},
	error::FlowGraphError,
};

pub(crate) struct TakeCompiler {
	pub input: Box<QueryPlan>,
	pub limit: usize,
}

impl TryFrom<TakeNode> for TakeCompiler {
	type Error = FlowGraphError;

	fn try_from(node: TakeNode) -> Result<Self, FlowGraphError> {
		let TakeLimit::Literal(limit) = node.take else {
			return Err(FlowGraphError::UnsupportedNode {
				kind: "take with a variable",
			});
		};
		Ok(Self {
			input: node.input,
			limit,
		})
	}
}

impl CompileOperator for TakeCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let input_node = compiler.compile_plan(txn, *self.input)?;

		let node_id = compiler.add_node(
			txn,
			OperatorDef::Take {
				limit: self.limit,
			},
		)?;

		compiler.add_edge(txn, &input_node, &node_id)?;
		Ok(node_id)
	}
}
