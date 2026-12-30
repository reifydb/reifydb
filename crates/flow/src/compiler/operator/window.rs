// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::WindowKind,
	flow::operator::OperatorDef,
	interface::catalog::flow::OperatorId,
	operator_with::{WindowWith, Windows},
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{nodes::WindowNode, query::QueryPlan};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	aggregate::AggregateContext,
	compiler::{CompileOperator, FlowCompiler, operator::aggregate_validation::validate_flow_aggregations},
};

pub(crate) struct WindowCompiler {
	pub input: Option<Box<QueryPlan>>,
	pub group_by: Vec<Expression>,
	pub aggregations: Vec<Expression>,
	pub with: WindowWith,
}

impl From<WindowNode> for WindowCompiler {
	fn from(node: WindowNode) -> Self {
		Self {
			input: node.input,
			group_by: node.group_by,
			aggregations: node.aggregations,
			with: node.with,
		}
	}
}

impl CompileOperator for WindowCompiler {
	fn compile(self, compiler: &mut FlowCompiler, txn: &mut Transaction<'_>) -> Result<OperatorId, ValueError> {
		let kinds: Vec<&WindowKind> = match &self.with.windows {
			Windows::Members(members) => members.iter().map(|member| &member.window).collect(),
			_ => vec![self.with.window()?.0],
		};
		for kind in kinds {
			validate_flow_aggregations(
				&compiler.routines,
				&self.aggregations,
				AggregateContext::Windowed,
				Some(kind),
				compiler.sink.as_ref(),
			)?;
		}

		let input_node = if let Some(input) = self.input {
			Some(compiler.compile_plan(txn, *input)?)
		} else {
			None
		};

		let node_id = compiler.add_node(
			txn,
			OperatorDef::Window {
				group_by: self.group_by,
				aggregations: self.aggregations,
				with: self.with,
			},
		)?;

		if let Some(input_node) = input_node {
			compiler.add_edge(txn, &input_node, &node_id)?;
		}

		Ok(node_id)
	}
}
