// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{flow::operator::OperatorDef, interface::catalog::flow::OperatorId};
use reifydb_rql_compiler::expression::variant::{resolve_enum_equality, text_literal};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{
	nodes::FilterNode,
	query::{QueryPlan, extract_resolved_source},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::compiler::{CompileOperator, FlowCompiler};

pub(crate) struct FilterCompiler {
	pub input: Box<QueryPlan>,
	pub conditions: Vec<Expression>,
}

impl From<FilterNode> for FilterCompiler {
	fn from(node: FilterNode) -> Self {
		Self {
			input: node.input,
			conditions: node.conditions,
		}
	}
}

impl CompileOperator for FilterCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let mut conditions = self.conditions;
		if let Some(source) = extract_resolved_source(&self.input) {
			let mut tx = txn.reborrow();
			let columns = source.lookup();
			for expr in &mut conditions {
				resolve_enum_equality(expr, &columns, &compiler.catalog, &mut tx, &mut text_literal)?;
			}
		}

		let input_node = compiler.compile_plan(txn, *self.input)?;

		let node_id = compiler.add_node(
			txn,
			OperatorDef::Filter {
				conditions,
			},
		)?;

		compiler.add_edge(txn, &input_node, &node_id)?;
		Ok(node_id)
	}
}
