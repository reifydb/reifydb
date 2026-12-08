// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql::{
	nodes::{
		ExtendNode as RqlExtendNode, FilterNode as RqlFilterNode, MapNode as RqlMapNode,
		PatchNode as RqlPatchNode,
	},
	query::extract_resolved_source,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use super::{Mode, compile_in};
use crate::vm::volcano::{
	NoopNode,
	extend::{ExtendNode, ExtendWithoutInputNode},
	filter::FilterNode,
	generator::{GeneratorNode, is_row_changing_call},
	map::{MapNode, MapWithoutInputNode},
	patch::PatchNode,
	query::{QueryContext, QueryNode},
};

pub(crate) fn compile_filter<'a>(
	node: RqlFilterNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let source = extract_resolved_source(&node.input);
	let input_node = compile_in(*node.input, rx, context.clone(), mode)?;
	Ok(Box::new(FilterNode::with_source(input_node, node.conditions, source, "filter", context, rx)?))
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
		return Ok(Box::new(MapNode::new(input_node, node.map, source, context, rx)?));
	}
	if let [expression] = node.map.as_slice()
		&& is_row_changing_call(expression, &context)
	{
		return Ok(Box::new(match mode {
			Mode::Run => GeneratorNode::from_call(expression, &context)?,
			Mode::Type(_) => GeneratorNode::typed_call(expression, &context)?,
		}));
	}
	match mode {
		Mode::Run => Ok(Box::new(MapWithoutInputNode::new(node.map, context, rx)?)),
		Mode::Type(_) => Ok(Box::new(MapNode::new(Box::new(NoopNode), node.map, None, context, rx)?)),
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
		Ok(Box::new(ExtendNode::new(input_node, node.extend, source, context, rx)?))
	} else if let Mode::Type(_) = mode {
		Ok(Box::new(ExtendNode::new(Box::new(NoopNode), node.extend, None, context, rx)?))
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
	Ok(Box::new(PatchNode::new(input_node, node.assignments, source, context, rx)?))
}
