// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::error::EngineError;
use reifydb_rql_evaluate::error::EvaluateError;
use reifydb_rql_plan::{
	nodes::{
		AggregateNode as RqlAggregateNode, AssertNode as RqlAssertNode, DistinctNode as RqlDistinctNode,
		ExtendNode as RqlExtendNode, FilterNode as RqlFilterNode, GateNode as RqlGateNode,
		MapNode as RqlMapNode, PatchNode as RqlPatchNode, SortNode as RqlSortNode, TakeLimit,
		TakeNode as RqlTakeNode,
	},
	query::{QueryPlan as RqlQueryPlan, extract_resolved_source},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use super::{Mode, compile_in};
use crate::vm::volcano::{
	NoopNode,
	aggregate::AggregateNode,
	assert::{AssertNode, AssertWithoutInputNode},
	distinct::DistinctNode,
	extend::{ExtendNode, ExtendWithoutInputNode},
	filter::FilterNode,
	map::{MapNode, MapWithoutInputNode},
	patch::PatchNode,
	query::{QueryContext, QueryNode},
	sort::SortNode,
	take::TakeNode,
	top_k::TopKNode,
};

pub(crate) fn compile_filter<'a>(
	node: RqlFilterNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let source = extract_resolved_source(&node.input);
	let input_node = compile_in(*node.input, rx, context.clone(), mode)?;
	Ok(Box::new(FilterNode::with_source(input_node, node.conditions, source, "filter", context, rx, mode)?))
}

pub(crate) fn compile_map<'a>(
	node: RqlMapNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	if let Some(input) = node.input {
		let source = extract_resolved_source(&input);
		let input_node = compile_in(*input, rx, context.clone(), mode)?;
		return Ok(Box::new(MapNode::new(input_node, node.map, &node.forward, source, context, rx, mode)?));
	}
	if mode.runs() {
		Ok(Box::new(MapWithoutInputNode::new(node.map, context, rx)?))
	} else {
		Ok(Box::new(MapNode::new(Box::new(NoopNode), node.map, &node.forward, None, context, rx, mode)?))
	}
}

pub(crate) fn compile_extend<'a>(
	node: RqlExtendNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	if let Some(input) = node.input {
		let source = extract_resolved_source(&input);
		let input_node = compile_in(*input, rx, context.clone(), mode)?;
		Ok(Box::new(ExtendNode::new(input_node, node.extend, source, context, rx, mode)?))
	} else if let Mode::Type(_) = mode {
		Ok(Box::new(ExtendNode::new(Box::new(NoopNode), node.extend, None, context, rx, mode)?))
	} else {
		Ok(Box::new(ExtendWithoutInputNode::new(node.extend, context, rx)?))
	}
}

pub(crate) fn compile_patch<'a>(
	node: RqlPatchNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let input = node.input.expect("Patch requires input");
	let source = extract_resolved_source(&input);
	let input_node = compile_in(*input, rx, context.clone(), mode)?;
	Ok(Box::new(PatchNode::new(input_node, node.assignments, &node.forward, source, context, rx, mode)?))
}

pub(crate) fn compile_aggregate(
	node: RqlAggregateNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let input_node = compile_in(*node.input, rx, context.clone(), mode)?;
	Ok(Box::new(AggregateNode::new(input_node, node.by, node.map, context, rx, mode)?))
}

pub(crate) fn compile_distinct(
	node: RqlDistinctNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let input_node = compile_in(*node.input, rx, context, mode)?;
	Ok(Box::new(DistinctNode::new(input_node, node.columns)?))
}

pub(crate) fn compile_gate(
	node: RqlGateNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let input_node = compile_in(*node.input, rx, context.clone(), mode)?;
	Ok(Box::new(FilterNode::new(input_node, node.conditions, "gate", context, rx, mode)?))
}

pub(crate) fn compile_sort(
	node: RqlSortNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let input_node = compile_in(*node.input, rx, context, mode)?;
	Ok(Box::new(SortNode::new(input_node, node.by)?))
}

fn take_limit(context: &QueryContext, name: &str) -> Result<usize, ValueError> {
	let Some(variable) = context.symbols.get(name) else {
		return Err(EvaluateError::VariableNotFound {
			name: name.to_string(),
		}
		.into());
	};
	let limit = variable.as_scalar().and_then(|(value, _)| value.to_usize());
	limit.ok_or_else(|| {
		EngineError::TakeLimitInvalid {
			name: name.to_string(),
		}
		.into()
	})
}

pub(crate) fn compile_take(
	node: RqlTakeNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let limit = match node.take {
		TakeLimit::Literal(limit) => limit,
		TakeLimit::Variable(ref name) => take_limit(&context, name)?,
	};
	if let RqlQueryPlan::Sort(sort_node) = *node.input {
		let input_node = compile_in(*sort_node.input, rx, context, mode)?;
		return Ok(Box::new(TopKNode::new(input_node, sort_node.by, limit)?));
	}
	let input_node = compile_in(*node.input, rx, context, mode)?;
	Ok(Box::new(TakeNode::new(input_node, limit)?))
}

pub(crate) fn compile_assert(
	node: RqlAssertNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let Some(input) = node.input else {
		return Ok(Box::new(AssertWithoutInputNode::new(node.conditions, node.message, context)?));
	};
	let input_node = compile_in(*input, rx, context.clone(), mode)?;
	Ok(Box::new(AssertNode::new(input_node, node.conditions, node.message, context)?))
}
