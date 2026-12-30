// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{flow::operator::OperatorDef, interface::catalog::flow::OperatorId, operator_with::ApplyWith};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{nodes::ApplyNode, query::QueryPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::compiler::{CompileOperator, FlowCompiler};

pub(crate) struct ApplyCompiler {
	pub input: Option<Box<QueryPlan>>,
	pub operator: Fragment,
	pub params: Vec<Expression>,
	pub with: ApplyWith,
}

impl From<ApplyNode> for ApplyCompiler {
	fn from(node: ApplyNode) -> Self {
		Self {
			input: node.input,
			operator: node.operator,
			params: node.params,
			with: node.with,
		}
	}
}

impl CompileOperator for ApplyCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let input_node = if let Some(input) = self.input {
			Some(compiler.compile_plan(txn, *input)?)
		} else {
			None
		};

		let node_id = compiler.add_node(
			txn,
			OperatorDef::Apply {
				operator: self.operator.text().to_string(),
				params: self.params,
				with: self.with,
			},
		)?;

		if let Some(input) = input_node {
			compiler.add_edge(txn, &input, &node_id)?;
		}

		Ok(node_id)
	}
}
