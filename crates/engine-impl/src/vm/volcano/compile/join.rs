// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::layout::LayoutColumn;
use reifydb_flow::{
	pick::BoundPick,
	time_domain::{JoinTime, view_time_domain},
};
use reifydb_model::{
	common::TimeDomain, error::diagnostic::operation::join_key_type_mismatch,
	interface::resolved::object::ResolvedObject, internal_err, row::JoinPick,
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{
	nodes::{JoinInnerNode, JoinLeftNode, JoinNaturalNode},
	query::QueryPlan,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error, error::ValueError, fragment::Fragment, value::value_type::ValueType};

use super::{Mode, compile_in, extract_source_name_from_query};
use crate::vm::volcano::{
	join::{
		hash,
		hash::{
			HashJoinNode,
			equi::{EquiJoinAnalysis, list_key_pairs},
		},
		natural::NaturalJoinNode,
		nested_loop::NestedLoopJoinNode,
	},
	query::{QueryContext, QueryNode},
};

struct JoinPlans {
	left: Box<QueryPlan>,
	right: Box<QueryPlan>,
	alias: Option<Fragment>,
	pick: Option<JoinPick>,
}

struct JoinInputs {
	left: Box<dyn QueryNode>,
	right: Box<dyn QueryNode>,
	alias: Option<Fragment>,
	time: JoinTime,
	pick: Option<BoundPick>,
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
		pick: node.with.pick,
	};
	let inputs = compile_inputs(plans, rx, &context, mode)?;
	refuse_different_enums(&inputs, &node.on, rx, &context)?;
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
		pick: node.with.pick,
	};
	let inputs = compile_inputs(plans, rx, &context, mode)?;
	refuse_different_enums(&inputs, &node.on, rx, &context)?;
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
		pick: node.with.pick,
	};
	let inputs = compile_inputs(plans, rx, &context, mode)?;
	refuse_different_shared_enums(&inputs, &node.fragment, rx, &context)?;
	let join = NaturalJoinNode::new(
		inputs.left,
		inputs.right,
		node.join_type,
		inputs.alias,
		left_name,
		node.fragment,
		inputs.time,
		inputs.pick,
		context,
	)?;
	let join = Box::new(join);
	Ok(join)
}

fn refuse_different_enums(
	inputs: &JoinInputs,
	on: &[Expression],
	rx: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<(), ValueError> {
	let mut pairs = Vec::new();
	for expression in on {
		list_key_pairs(expression, &mut pairs);
	}
	for (left, right) in pairs {
		let left_enum = inputs.left.layout().shown_enum_column(left.0.name.text());
		let right_enum = inputs.right.layout().shown_enum_column(right.column.name.text());
		if let (Some(left_enum), Some(right_enum)) = (left_enum, right_enum) {
			ensure_same_enum(left_enum, right_enum, &left.0.name, rx, context)?;
		}
	}
	Ok(())
}

fn refuse_different_shared_enums(
	inputs: &JoinInputs,
	fragment: &Fragment,
	rx: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<(), ValueError> {
	let right = inputs.right.layout();
	for left in inputs.left.layout().user_columns() {
		if let Some(index) = right.position(&left.name) {
			ensure_same_enum(left, &right.columns()[index], fragment, rx, context)?;
		}
	}
	Ok(())
}

fn ensure_same_enum(
	left: &LayoutColumn,
	right: &LayoutColumn,
	fragment: &Fragment,
	rx: &mut Transaction<'_>,
	context: &QueryContext,
) -> Result<(), ValueError> {
	let (Some(left), Some(right)) = (left.field_type.sumtype, right.field_type.sumtype) else {
		return Ok(());
	};
	if left == right {
		return Ok(());
	}
	let catalog = &context.services.catalog;
	let left = ValueType::enum_named(catalog.enum_name(rx, left)?);
	let right = ValueType::enum_named(catalog.enum_name(rx, right)?);
	Err(error!(join_key_type_mismatch(fragment.clone(), left, right)))
}

fn compile_inputs(
	plans: JoinPlans,
	rx: &mut Transaction<'_>,
	context: &Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<JoinInputs, ValueError> {
	let source_name = extract_source_name_from_query(&plans.right);
	let alias = plans.alias.or(source_name).or_else(|| Some(Fragment::internal("other")));
	let catalog = &context.services.catalog;
	let left_event = event_only(catalog, rx, &plans.left)?;
	let right_event = event_only(catalog, rx, &plans.right)?;
	let time = match (left_event, right_event) {
		(true, false) => JoinTime::Left,
		(false, true) => JoinTime::Right,
		_ => JoinTime::Newer,
	};
	let left = compile_in(*plans.left, rx, context.clone(), mode)?;
	let right = compile_in(*plans.right, rx, context.clone(), mode)?;
	let pick = plans.pick.map(|pick| bind_pick(&pick, right.as_ref(), &alias)).transpose()?;
	Ok(JoinInputs {
		left,
		right,
		alias,
		time,
		pick,
	})
}

fn bind_pick(pick: &JoinPick, right: &dyn QueryNode, alias: &Option<Fragment>) -> Result<BoundPick, ValueError> {
	let name = alias.as_ref().map_or("the right input", |alias| alias.text());
	BoundPick::bind(right.layout(), pick, name)
}

fn event_only(catalog: &Catalog, rx: &mut Transaction<'_>, plan: &QueryPlan) -> Result<bool, ValueError> {
	let both = |rx: &mut Transaction<'_>, left: &QueryPlan, right: &QueryPlan| -> Result<bool, ValueError> {
		Ok(event_only(catalog, rx, left)? && event_only(catalog, rx, right)?)
	};
	let optional = |rx: &mut Transaction<'_>, input: &Option<Box<QueryPlan>>| -> Result<bool, ValueError> {
		match input {
			Some(input) => event_only(catalog, rx, input),
			None => Ok(false),
		}
	};
	match plan {
		QueryPlan::TableScan(node) => Ok(node.source.def().time.domain() == TimeDomain::Event),
		QueryPlan::IndexScan(node) => Ok(node.source.def().time.domain() == TimeDomain::Event),
		QueryPlan::ViewScan(node) => {
			Ok(view_time_domain(catalog, &mut rx.reborrow(), node.source.def().id())? == TimeDomain::Event)
		}
		QueryPlan::RingBufferScan(node) => Ok(node.source.def().time.domain() == TimeDomain::Event),
		QueryPlan::SeriesScan(node) => Ok(node.source.def().time.domain() == TimeDomain::Event),
		QueryPlan::QueueScan(node) => Ok(node.source.def().time.domain() == TimeDomain::Event),
		QueryPlan::RowPointLookup(node) => {
			Ok(object_event_only(catalog, rx, &node.source)? && event_only(catalog, rx, &node.fallback)?)
		}
		QueryPlan::RowRangeScan(node) => {
			Ok(object_event_only(catalog, rx, &node.source)? && event_only(catalog, rx, &node.fallback)?)
		}
		QueryPlan::PendingAccess(_) => {
			internal_err!("a pending access path reached the engine before the copy step chose it")
		}
		QueryPlan::ReturningScan(node) => object_event_only(catalog, rx, &node.source),
		QueryPlan::PartitionParameterScan(node) => event_only(catalog, rx, &node.scan),
		QueryPlan::SeriesParameterScan(node) => event_only(catalog, rx, &node.scan),
		QueryPlan::Aggregate(node) => event_only(catalog, rx, &node.input),
		QueryPlan::Distinct(node) => event_only(catalog, rx, &node.input),
		QueryPlan::Changes(node) => event_only(catalog, rx, &node.input),
		QueryPlan::Filter(node) => event_only(catalog, rx, &node.input),
		QueryPlan::Gate(node) => event_only(catalog, rx, &node.input),
		QueryPlan::Take(node) => event_only(catalog, rx, &node.input),
		QueryPlan::Sort(node) => event_only(catalog, rx, &node.input),
		QueryPlan::Lookup(node) => event_only(catalog, rx, &node.left),
		QueryPlan::Returning(node) => event_only(catalog, rx, &node.post),
		QueryPlan::Assert(node) => optional(rx, &node.input),
		QueryPlan::Map(node) => optional(rx, &node.input),
		QueryPlan::Extend(node) => optional(rx, &node.input),
		QueryPlan::Patch(node) => optional(rx, &node.input),
		QueryPlan::Apply(node) => optional(rx, &node.input),
		QueryPlan::Window(node) => optional(rx, &node.input),
		QueryPlan::JoinInner(node) => both(rx, &node.left, &node.right),
		QueryPlan::JoinLeft(node) => both(rx, &node.left, &node.right),
		QueryPlan::JoinNatural(node) => both(rx, &node.left, &node.right),
		QueryPlan::Union(node) => both(rx, &node.left, &node.right),
		QueryPlan::RemoteScan(_)
		| QueryPlan::TableVirtualScan(_)
		| QueryPlan::DictionaryScan(_)
		| QueryPlan::InlineData(_)
		| QueryPlan::Generator(_)
		| QueryPlan::Variable(_)
		| QueryPlan::Environment(_)
		| QueryPlan::RunTests(_)
		| QueryPlan::CallFunction(_)
		| QueryPlan::SharedInput
		| QueryPlan::SharedWindow => Ok(false),
	}
}

fn object_event_only(catalog: &Catalog, rx: &mut Transaction<'_>, object: &ResolvedObject) -> Result<bool, ValueError> {
	let domain = match object {
		ResolvedObject::Table(table) => table.def().time.domain(),
		ResolvedObject::RingBuffer(ringbuffer) => ringbuffer.def().time.domain(),
		ResolvedObject::Series(series) => series.def().time.domain(),
		ResolvedObject::Queue(queue) => queue.def().time.domain(),
		ResolvedObject::View(view) => view_time_domain(catalog, &mut rx.reborrow(), view.def().id())?,
		ResolvedObject::DeferredView(view) => view_time_domain(catalog, &mut rx.reborrow(), view.def().id())?,
		ResolvedObject::TransactionalView(view) => {
			view_time_domain(catalog, &mut rx.reborrow(), view.def().id())?
		}
		ResolvedObject::TableVirtual(_) | ResolvedObject::Dictionary(_) => return Ok(false),
	};
	Ok(domain == TimeDomain::Event)
}

fn build_nested_inner(
	inputs: JoinInputs,
	on: Vec<Expression>,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(NestedLoopJoinNode::new_inner(
		inputs.left,
		inputs.right,
		on,
		inputs.alias,
		inputs.time,
		inputs.pick,
		context,
	)?))
}

fn build_hash_inner(
	inputs: JoinInputs,
	analysis: EquiJoinAnalysis,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(HashJoinNode::new_inner(
		inputs.left,
		inputs.right,
		analysis,
		inputs.alias,
		inputs.time,
		inputs.pick,
		context,
	)?))
}

fn build_nested_left(
	inputs: JoinInputs,
	on: Vec<Expression>,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(NestedLoopJoinNode::new_left(
		inputs.left,
		inputs.right,
		on,
		inputs.alias,
		inputs.time,
		inputs.pick,
		context,
	)?))
}

fn build_hash_left(
	inputs: JoinInputs,
	analysis: EquiJoinAnalysis,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(HashJoinNode::new_left(
		inputs.left,
		inputs.right,
		analysis,
		inputs.alias,
		inputs.time,
		inputs.pick,
		context,
	)?))
}
