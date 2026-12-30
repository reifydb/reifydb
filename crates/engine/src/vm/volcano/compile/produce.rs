// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql_plan::nodes::{
	CallFunctionNode as RqlCallFunctionNode, GeneratorNode as RqlGeneratorNode,
	InlineDataNode as RqlInlineDataNode, ReturningNode as RqlReturningNode,
	ReturningScanNode as RqlReturningScanNode, RunTestsNode as RqlRunTestsNode, VariableNode as RqlVariableNode,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use super::{Mode, compile_in};
use crate::vm::volcano::{
	environment::EnvironmentNode,
	generator::GeneratorNode,
	inline::InlineDataNode,
	query::{QueryContext, QueryNode},
	returning::{ReturningNode, ReturningScanNode},
	run_tests::RunTestsQueryNode,
	variable::VariableNode,
};

pub(crate) fn compile_inline_data(
	node: RqlInlineDataNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(InlineDataNode::new(node.rows.into_rows(), context, rx)?))
}

pub(crate) fn compile_generator(
	node: RqlGeneratorNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	if let Mode::Type(typing) = mode {
		return Ok(Box::new(GeneratorNode::typed(node.name, node.expressions, &context, typing)?));
	}
	Ok(Box::new(GeneratorNode::new(node.name, node.expressions, &context, rx)?))
}

pub(crate) fn compile_call(
	node: RqlCallFunctionNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	if let Mode::Type(typing) = mode {
		return Ok(Box::new(GeneratorNode::typed(node.name, node.arguments, &context, typing)?));
	}
	Ok(Box::new(GeneratorNode::new(node.name, node.arguments, &context, rx)?))
}

pub(crate) fn compile_variable(
	node: RqlVariableNode,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(VariableNode::new(node.variable_expr, &context)?))
}

pub(crate) fn compile_returning_scan(
	node: RqlReturningScanNode,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(ReturningScanNode::new(node.half, &context)?))
}

pub(crate) fn compile_returning(
	node: RqlReturningNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let post = compile_in(*node.post, rx, context.clone(), mode)?;
	let Some(pre) = node.pre else {
		return Ok(post);
	};
	let pre = compile_in(*pre, rx, context, mode)?;
	Ok(Box::new(ReturningNode::new(post, pre)?))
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
