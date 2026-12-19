// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::expression::Expression;
use reifydb_rql_compiler::{
	nodes::{JoinInnerNode, JoinLeftNode, JoinNaturalNode},
	query::QueryPlan,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use super::{Mode, compile_in, extract_source_name_from_query};
use crate::vm::volcano::{
	join::{
		hash::{self, HashJoinNode, equi::EquiJoinAnalysis},
		natural::NaturalJoinNode,
		nested_loop::NestedLoopJoinNode,
	},
	query::{QueryContext, QueryNode},
};

struct JoinPlans {
	left: Box<QueryPlan>,
	right: Box<QueryPlan>,
	alias: Option<Fragment>,
}

struct JoinInputs {
	left: Box<dyn QueryNode>,
	right: Box<dyn QueryNode>,
	alias: Option<Fragment>,
}

pub(crate) fn compile_inner_join(
	node: JoinInnerNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let plans = JoinPlans {
		left: node.left,
		right: node.right,
		alias: node.alias,
	};
	let inputs = compile_inputs(plans, rx, &context, mode)?;
	let analysis = hash::equi::extract_equi_keys(&node.on);
	match analysis.equi_keys.is_empty() {
		true => build_nested_inner(inputs, node.on, context),
		false => build_hash_inner(inputs, analysis, context),
	}
}

pub(crate) fn compile_left_join(
	node: JoinLeftNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let plans = JoinPlans {
		left: node.left,
		right: node.right,
		alias: node.alias,
	};
	let inputs = compile_inputs(plans, rx, &context, mode)?;
	let analysis = hash::equi::extract_equi_keys(&node.on);
	match analysis.equi_keys.is_empty() {
		true => build_nested_left(inputs, node.on, context),
		false => build_hash_left(inputs, analysis, context),
	}
}

pub(crate) fn compile_natural_join(
	node: JoinNaturalNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let left_name = extract_source_name_from_query(&node.left);
	let plans = JoinPlans {
		left: node.left,
		right: node.right,
		alias: node.alias,
	};
	let inputs = compile_inputs(plans, rx, &context, mode)?;
	let join = NaturalJoinNode::new(
		inputs.left,
		inputs.right,
		node.join_type,
		inputs.alias,
		left_name,
		node.fragment,
		context,
	)?;
	let join = Box::new(join);
	Ok(join)
}

fn compile_inputs(
	plans: JoinPlans,
	rx: &mut Transaction<'_>,
	context: &Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<JoinInputs, ValueError> {
	let source_name = extract_source_name_from_query(&plans.right);
	let alias = plans.alias.or(source_name).or_else(|| Some(Fragment::internal("other")));
	Ok(JoinInputs {
		left: compile_in(*plans.left, rx, context.clone(), mode)?,
		right: compile_in(*plans.right, rx, context.clone(), mode)?,
		alias,
	})
}

fn build_nested_inner(
	inputs: JoinInputs,
	on: Vec<Expression>,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(NestedLoopJoinNode::new_inner(inputs.left, inputs.right, on, inputs.alias, context)?))
}

fn build_hash_inner(
	inputs: JoinInputs,
	analysis: EquiJoinAnalysis,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(HashJoinNode::new_inner(inputs.left, inputs.right, analysis, inputs.alias, context)?))
}

fn build_nested_left(
	inputs: JoinInputs,
	on: Vec<Expression>,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(NestedLoopJoinNode::new_left(inputs.left, inputs.right, on, inputs.alias, context)?))
}

fn build_hash_left(
	inputs: JoinInputs,
	analysis: EquiJoinAnalysis,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(HashJoinNode::new_left(inputs.left, inputs.right, analysis, inputs.alias, context)?))
}
