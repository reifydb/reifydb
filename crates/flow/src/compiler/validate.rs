// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	error::diagnostic::{
		ephemeral_subscription::ephemeral_subscription_operation_unsupported,
		flow::{flow_sort_must_be_terminal, flow_window_requires_a_timed_source},
		operation::lookup_outside_deferred_view,
	},
	flow::{dag::FlowDag, operator::OperatorDef},
};
use reifydb_rql_plan::query::QueryPlan;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::compiler::child_plans;

pub(crate) fn validate_ephemeral_subscription_plan(plan: &QueryPlan) -> Result<(), ValueError> {
	match plan {
		QueryPlan::Filter(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::RowPointLookup(n) => validate_ephemeral_subscription_plan(&n.fallback),
		QueryPlan::RowRangeScan(n) => validate_ephemeral_subscription_plan(&n.fallback),
		QueryPlan::PartitionParameterScan(n) => validate_ephemeral_subscription_plan(&n.scan),
		QueryPlan::SeriesParameterScan(n) => validate_ephemeral_subscription_plan(&n.scan),
		QueryPlan::Gate(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::Take(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::Distinct(n) => validate_ephemeral_subscription_plan(&n.input),
		QueryPlan::Map(n) => match &n.input {
			Some(input) => validate_ephemeral_subscription_plan(input),
			None => Ok(()),
		},
		QueryPlan::Extend(n) => match &n.input {
			Some(input) => validate_ephemeral_subscription_plan(input),
			None => Ok(()),
		},
		QueryPlan::TableScan(_)
		| QueryPlan::ViewScan(_)
		| QueryPlan::RingBufferScan(_)
		| QueryPlan::SeriesScan(_)
		| QueryPlan::InlineData(_) => Ok(()),
		QueryPlan::Lookup(n) => Err(ValueError(Box::new(lookup_outside_deferred_view(
			n.alias.clone().unwrap_or(Fragment::None),
		)))),
		other => Err(ValueError(Box::new(ephemeral_subscription_operation_unsupported(other.name())))),
	}
}

pub(crate) fn validate_sort_terminal(plan: &QueryPlan) -> Result<(), ValueError> {
	let has_deeper_sort = match plan {
		QueryPlan::Sort(n) => contains_sort(&n.input),
		other => contains_sort(other),
	};
	if has_deeper_sort {
		return Err(ValueError(Box::new(flow_sort_must_be_terminal())));
	}
	Ok(())
}

pub(crate) fn contains_sort(plan: &QueryPlan) -> bool {
	matches!(plan, QueryPlan::Sort(_)) || child_plans(plan).iter().any(|child| contains_sort(child))
}

fn has_window(flow: &FlowDag) -> bool {
	flow.get_operator_ids().any(|operator_id| {
		flow.get_operator(&operator_id)
			.is_some_and(|operator| matches!(operator.ty, OperatorDef::Window { .. }))
	})
}

pub(crate) fn validate_temporal_operators(flow: &FlowDag) -> Result<(), ValueError> {
	if has_window(flow) && !flow.has_timed_source() {
		return Err(ValueError(Box::new(flow_window_requires_a_timed_source())));
	}
	Ok(())
}

pub(crate) fn has_real_source(flow: &FlowDag) -> bool {
	flow.get_operator_ids().any(|operator_id| {
		if let Some(operator) = flow.get_operator(&operator_id) {
			matches!(
				operator.ty,
				OperatorDef::SourceTable { .. }
					| OperatorDef::SourceView { .. } | OperatorDef::SourceRingBuffer { .. }
					| OperatorDef::SourceSeries { .. }
			)
		} else {
			false
		}
	})
}
