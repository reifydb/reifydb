// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod join;
mod parameter;
mod produce;
mod routine_rows;
mod scan;
mod source;
mod transform;
mod unsupported;
mod vtable;

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_engine_api::error::EngineError;
use reifydb_model::internal_err;
use reifydb_rql_plan::query::QueryPlan as RqlQueryPlan;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::vm::{
	analyze::{Analyzed, Recorder},
	volcano::{
		compile::source::extract_source_name_from_query,
		query::{QueryContext, QueryNode},
		scan::guarded::GuardedScan,
	},
};

#[instrument(name = "volcano::compile", level = "debug", skip_all)]
pub(crate) fn compile<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile_in(plan, rx, context, Mode::Run)
}

#[derive(Clone, Copy)]
pub(crate) enum Mode<'u> {
	Run,
	Type(&'u Typing<'u>),
	Analyze(&'u Recorder),
}

impl Mode<'_> {
	pub(crate) fn runs(&self) -> bool {
		!matches!(self, Mode::Type(_))
	}
}

pub(crate) fn compile_analyzed<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	recorder: &Recorder,
) -> Result<Box<dyn QueryNode>, ValueError> {
	compile_in(plan, rx, context, Mode::Analyze(recorder))
}

pub(crate) fn built(node: Box<dyn QueryNode>, mode: Mode<'_>, scan: bool) -> Box<dyn QueryNode> {
	match mode {
		Mode::Analyze(recorder) if node.analyzed().is_none() => Box::new(Analyzed::new(node, recorder, scan)),
		Mode::Run if scan => Box::new(GuardedScan::new(node)),
		Mode::Run | Mode::Type(_) | Mode::Analyze(_) => node,
	}
}

pub(crate) struct Typing<'u> {
	pub(crate) name: &'u str,
	pub(crate) fragment: &'u Fragment,
}

impl Typing<'_> {
	pub(crate) fn refuse(&self, reason: &str) -> ValueError {
		EngineError::ReturnTypeRequired {
			name: self.name.to_string(),
			reason: reason.to_string(),
			fragment: self.fragment.clone(),
		}
		.into()
	}
}

pub(crate) fn plan_layout<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	typing: &Typing<'_>,
) -> Result<RowLayout, ValueError> {
	let mode = Mode::Type(typing);
	let node = compile_in(plan, rx, context, mode)?;
	let layout = node.layout();
	let owned = layout.clone();
	Ok(owned)
}

pub(crate) fn compile_in<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let scan = reads_a_source(&plan);
	let node = compile_plan(plan, rx, context, mode)?;
	Ok(built(node, mode, scan))
}

fn reads_a_source(plan: &RqlQueryPlan) -> bool {
	matches!(
		plan,
		RqlQueryPlan::TableScan(_)
			| RqlQueryPlan::ViewScan(_)
			| RqlQueryPlan::RingBufferScan(_)
			| RqlQueryPlan::QueueScan(_)
			| RqlQueryPlan::DictionaryScan(_)
			| RqlQueryPlan::SeriesScan(_)
			| RqlQueryPlan::IndexScan(_)
			| RqlQueryPlan::RowPointLookup(_)
			| RqlQueryPlan::RowRangeScan(_)
			| RqlQueryPlan::PartitionParameterScan(_)
			| RqlQueryPlan::SeriesParameterScan(_)
	)
}

fn compile_plan<'a>(
	plan: RqlQueryPlan,
	rx: &mut Transaction<'a>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match plan {
		RqlQueryPlan::Aggregate(node) => transform::compile_aggregate(node, rx, context, mode),
		RqlQueryPlan::Distinct(node) => transform::compile_distinct(node, rx, context, mode),
		RqlQueryPlan::Filter(node) => transform::compile_filter(node, rx, context, mode),
		RqlQueryPlan::Gate(node) => transform::compile_gate(node, rx, context, mode),
		RqlQueryPlan::Map(node) => transform::compile_map(node, rx, context, mode),
		RqlQueryPlan::Extend(node) => transform::compile_extend(node, rx, context, mode),
		RqlQueryPlan::Patch(node) => transform::compile_patch(node, rx, context, mode),
		RqlQueryPlan::Sort(node) => transform::compile_sort(node, rx, context, mode),
		RqlQueryPlan::Take(node) => transform::compile_take(node, rx, context, mode),
		RqlQueryPlan::Assert(node) => transform::compile_assert(node, rx, context, mode),
		RqlQueryPlan::JoinInner(node) => join::compile_inner_join(node, rx, context, mode),
		RqlQueryPlan::JoinLeft(node) => join::compile_left_join(node, rx, context, mode),
		RqlQueryPlan::JoinNatural(node) => join::compile_natural_join(node, rx, context, mode),
		RqlQueryPlan::TableScan(node) => scan::compile_table_scan(node, context, rx),
		RqlQueryPlan::ViewScan(node) => scan::compile_view_scan(node, context, rx),
		RqlQueryPlan::RingBufferScan(node) => scan::compile_ringbuffer_scan(node, context, rx),
		RqlQueryPlan::QueueScan(node) => scan::compile_queue_scan(node, context, rx),
		RqlQueryPlan::DictionaryScan(node) => scan::compile_dictionary_scan(node, context),
		RqlQueryPlan::SeriesScan(node) => scan::compile_series_scan(node, context),
		RqlQueryPlan::IndexScan(node) => scan::compile_index_scan(node, context),
		RqlQueryPlan::RemoteScan(node) => scan::compile_remote_scan(node, context, mode),
		RqlQueryPlan::TableVirtualScan(node) => vtable::compile_virtual_scan(node, context, rx, mode),
		RqlQueryPlan::RowPointLookup(node) => parameter::compile_row_point_lookup(node, rx, context, mode),
		RqlQueryPlan::RowRangeScan(node) => parameter::compile_row_range_scan(node, rx, context, mode),
		RqlQueryPlan::PartitionParameterScan(node) => {
			parameter::compile_partition_parameter_scan(node, rx, context, mode)
		}
		RqlQueryPlan::SeriesParameterScan(node) => {
			parameter::compile_series_parameter_scan(node, rx, context, mode)
		}
		RqlQueryPlan::PendingAccess(_) => {
			internal_err!("a pending access path reached the engine before the copy step chose it")
		}
		RqlQueryPlan::InlineData(node) => produce::compile_inline_data(node, context, rx),
		RqlQueryPlan::Generator(node) => produce::compile_generator(node, context, rx, mode),
		RqlQueryPlan::CallFunction(node) => produce::compile_call(node, context, rx, mode),
		RqlQueryPlan::Variable(node) => produce::compile_variable(node, context),
		RqlQueryPlan::ReturningScan(node) => produce::compile_returning_scan(node, context),
		RqlQueryPlan::Returning(node) => produce::compile_returning(node, rx, context, mode),
		RqlQueryPlan::Environment(_) => produce::compile_environment(),
		RqlQueryPlan::RunTests(node) => produce::compile_run_tests(node, context, rx, mode),
		RqlQueryPlan::SharedInput => unimplemented!("shared input only exists in flow compilation"),
		RqlQueryPlan::SharedWindow => unimplemented!("shared window only exists in flow compilation"),
		RqlQueryPlan::Lookup(node) => unsupported::compile_lookup(node, mode),
		RqlQueryPlan::Apply(node) => unsupported::compile_apply(node),
		RqlQueryPlan::Window(node) => unsupported::compile_window(node),
		RqlQueryPlan::Changes(node) => unsupported::compile_changes(node),
		RqlQueryPlan::Union(node) => unsupported::compile_union(node),
	}
}
