// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_compiler::query::QueryPlan as RqlQueryPlan;
use reifydb_value::fragment::Fragment;

pub(crate) fn extract_source_name_from_query(plan: &RqlQueryPlan) -> Option<Fragment> {
	let source = follow_inputs(plan)?;
	name_source(source)
}

fn follow_inputs(plan: &RqlQueryPlan) -> Option<&RqlQueryPlan> {
	let mut current = plan;
	loop {
		current = match current {
			RqlQueryPlan::Assert(node) => node.input.as_deref()?,
			RqlQueryPlan::Filter(node) => &node.input,
			RqlQueryPlan::Map(node) => node.input.as_deref()?,
			RqlQueryPlan::Take(node) => &node.input,
			source => return Some(source),
		};
	}
}

fn name_source(source: &RqlQueryPlan) -> Option<Fragment> {
	match source {
		RqlQueryPlan::TableScan(node) => Some(Fragment::internal(node.source.def().name.clone())),
		RqlQueryPlan::ViewScan(node) => Some(Fragment::internal(node.source.def().name())),
		RqlQueryPlan::RingBufferScan(node) => Some(Fragment::internal(node.source.def().name.clone())),
		RqlQueryPlan::DictionaryScan(node) => Some(Fragment::internal(node.source.def().name.clone())),
		RqlQueryPlan::SeriesScan(node) => Some(Fragment::internal(node.source.def().name.clone())),
		RqlQueryPlan::QueueScan(node) => Some(Fragment::internal(node.source.def().name.clone())),
		_ => None,
	}
}
