// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::expression::Expression;
use reifydb_rql::{
	nodes::{JoinInnerNode, JoinLeftNode, JoinNaturalNode},
	query::QueryPlan,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use super::{Mode, compile_in, extract_source_name_from_query};
use crate::vm::volcano::{
	join::{
		hash::{self, HashJoinNode},
		natural::NaturalJoinNode,
		nested_loop::NestedLoopJoinNode,
	},
	query::{QueryContext, QueryNode},
};

fn effective_alias(alias: Option<Fragment>, right: &QueryPlan) -> Option<Fragment> {
	let source_name = extract_source_name_from_query(right);
	alias.or(source_name).or_else(|| Some(Fragment::internal("other")))
}

fn compile_equi_or_nested<'a>(
	left: QueryPlan,
	right: Box<QueryPlan>,
	on: Vec<Expression>,
	alias: Option<Fragment>,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	is_left_join: bool,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let effective_alias = effective_alias(alias, &right);
	let left_node = compile_in(left, rx, context.clone(), mode)?;
	let right_node = compile_in(*right, rx, context.clone(), mode)?;

	let analysis = hash::equi::extract_equi_keys(&on);
	Ok(if !analysis.equi_keys.is_empty() {
		if is_left_join {
			Box::new(HashJoinNode::new_left(left_node, right_node, analysis, effective_alias, context)?)
		} else {
			Box::new(HashJoinNode::new_inner(left_node, right_node, analysis, effective_alias, context)?)
		}
	} else if is_left_join {
		Box::new(NestedLoopJoinNode::new_left(left_node, right_node, on, effective_alias, context)?)
	} else {
		Box::new(NestedLoopJoinNode::new_inner(left_node, right_node, on, effective_alias, context)?)
	})
}

pub(crate) fn compile_inner_join<'a>(
	node: JoinInnerNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile_equi_or_nested(*node.left, node.right, node.on, node.alias, rx, context, false, mode)
}

pub(crate) fn compile_left_join<'a>(
	node: JoinLeftNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile_equi_or_nested(*node.left, node.right, node.on, node.alias, rx, context, true, mode)
}

pub(crate) fn compile_natural_join<'a>(
	node: JoinNaturalNode,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let effective_alias = effective_alias(node.alias, &node.right);
	let left_name = extract_source_name_from_query(&node.left);
	let left_node = compile_in(*node.left, rx, context.clone(), mode)?;
	let right_node = compile_in(*node.right, rx, context.clone(), mode)?;
	Ok(Box::new(NaturalJoinNode::new(
		left_node,
		right_node,
		node.join_type,
		effective_alias,
		left_name,
		node.fragment,
		context,
	)?))
}
