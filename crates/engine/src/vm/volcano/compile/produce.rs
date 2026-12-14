// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql::nodes::{
	CallFunctionNode as RqlCallFunctionNode, GeneratorNode as RqlGeneratorNode,
	InlineDataNode as RqlInlineDataNode, RunTestsNode as RqlRunTestsNode, VariableNode as RqlVariableNode,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use super::Mode;
use crate::vm::volcano::{
	environment::EnvironmentNode,
	generator::GeneratorNode,
	inline::InlineDataNode,
	query::{QueryContext, QueryNode},
	run_tests::RunTestsQueryNode,
	variable::VariableNode,
};

pub(crate) fn compile_inline_data(
	node: RqlInlineDataNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(InlineDataNode::new(node.rows, context, rx)?))
}

pub(crate) fn compile_generator(
	node: RqlGeneratorNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match mode {
		Mode::Run => Ok(Box::new(GeneratorNode::new(node.name, node.expressions, &context, rx)?)),
		Mode::Type(typing) => {
			Ok(Box::new(GeneratorNode::typed(node.name, node.expressions, &context, typing)?))
		}
	}
}

pub(crate) fn compile_call(
	node: RqlCallFunctionNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match mode {
		Mode::Run => Ok(Box::new(GeneratorNode::new(node.name, node.arguments, &context, rx)?)),
		Mode::Type(typing) => Ok(Box::new(GeneratorNode::typed(node.name, node.arguments, &context, typing)?)),
	}
}

pub(crate) fn compile_variable(
	node: RqlVariableNode,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(VariableNode::new(node.variable_expr, &context)?))
}

pub(crate) fn compile_environment() -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(EnvironmentNode::new()?))
}

pub(crate) fn compile_run_tests(
	node: RqlRunTestsNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	if let Mode::Type(typing) = mode {
		return Err(typing.refuse("run tests"));
	}
	Ok(Box::new(RunTestsQueryNode::new(node, &context, rx)?))
}
