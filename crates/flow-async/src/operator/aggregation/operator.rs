// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem::take, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow::{
	aggregate::{AggregateContext, SlotKind},
	context::FlowContext,
	operator::source::decode_change,
};
use reifydb_flow_window::{
	coord::ByDateTime,
	engine::{EmitKind, config::WindowEngineConfig, tumbling::TumblingEngine},
	span::WindowSpan,
	state::seal::coord::Coord,
};
use reifydb_model::{
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	key::operator::state::group::GroupId,
	metrics::heap::OperatorSample,
	state::timer::StateStore,
};
use reifydb_routine_abi::{registry::Routines, value_call::rows_layout};
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{Value, datetime::DateTime},
};

use super::{
	accumulator::RowAccumulator,
	core::{Aggregation, EmitRow, slots::BoundInput},
	engine::{
		EngineBuckets, Routed, Routing, WindowGroups, distinct_row_runs, group_of, intern_partition_groups,
		route_into_buckets,
	},
};
use crate::operator::{DERIVED_SYSTEM_COLUMNS, HostOperator, OperatorOutput, host::HostContext, state::store};

pub struct AggregateOperator {
	core: Aggregation,
	input_layout: Option<RowLayout>,
}

impl AggregateOperator {
	pub fn new(
		parent_layout: Option<RowLayout>,
		operator: OperatorId,
		by: Vec<Expression>,
		map: Vec<Expression>,
		routines: Routines,
		runtime_context: RuntimeContext,
	) -> Result<Self, ValueError> {
		let input_layout = parent_layout.clone();
		Ok(Self {
			input_layout,
			core: Aggregation::new(
				operator,
				parent_layout,
				by,
				map,
				routines,
				runtime_context,
				AggregateContext::Grouped,
				Arc::new(FlowContext::default()),
			)?,
		})
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(Some(self.core.output_layout.clone().with_system_columns(DERIVED_SYSTEM_COLUMNS)?))
	}
}

impl HostOperator for AggregateOperator {
	fn id(&self) -> OperatorId {
		self.core.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let empty = RowLayout::empty();
		let input = match &self.input_layout {
			Some(layout) => layout,
			None if change.diffs.is_empty() => &empty,
			None => return internal_err!("aggregate {} has no input layout", self.core.operator.0),
		};
		let (layout, change) = decode_change(host, input, change)?;
		apply_aggregate_engine(&mut self.core, host, &layout, change)
	}

	fn sample(&self) -> Option<OperatorSample> {
		None
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		self.output_layout()
	}
}

pub fn apply_aggregate_engine(
	core: &mut Aggregation,
	host: &mut dyn HostContext,
	layout: &RowLayout,
	change: Change,
) -> Result<OperatorOutput, ValueError> {
	core.statement = StatementContext {
		time: change.changed_at,
	};
	let kinds = core.slot_kinds.clone().expect("aggregate requires representable slot kinds");

	let mut routing = Routing::default();

	for diff in change.diffs.iter() {
		match diff {
			Diff::Insert {
				post,
				..
			} => route_grouped(core, &bind(core, layout, post)?, post, true, &mut routing)?,
			Diff::Remove {
				pre,
				..
			} => route_grouped(core, &bind(core, layout, pre)?, pre, false, &mut routing)?,
			Diff::Update {
				pre,
				post,
				..
			} => {
				let pre_input = bind(core, layout, pre)?;
				let post_input = bind(core, layout, post)?;
				for (pre, post) in distinct_row_runs((&pre_input, &pre[..]), (&post_input, &post[..]))?
				{
					route_grouped(core, &pre_input, pre, false, &mut routing)?;
					route_grouped(core, &post_input, post, true, &mut routing)?;
				}
			}
		}
	}

	let Routed {
		buckets,
		group_values,
		arrival,
		..
	} = routing.finish();

	let windows: Vec<(Hash128, u64)> = arrival.iter().map(|(hash, span)| (*hash, span.start.to_order())).collect();
	let groups = intern_partition_groups(&windows);

	let diffs = finish_aggregate_engine(
		core,
		host,
		buckets,
		&group_values,
		arrival,
		&groups,
		&kinds,
		change.changed_at,
	)?;
	Ok(OperatorOutput::all(diffs, change.changed_at))
}

#[allow(clippy::too_many_arguments)]
fn finish_aggregate_engine(
	core: &mut Aggregation,
	host: &mut dyn HostContext,
	buckets: EngineBuckets,
	group_values: &HashMap<Hash128, Vec<Value>>,
	arrival: Vec<(Hash128, WindowSpan<ByDateTime>)>,
	groups: &WindowGroups,
	kinds: &[SlotKind],
	changed_at: DateTime,
) -> Result<Vec<Diff>, ValueError> {
	let mut engines = take(core.tumbling_engines());
	if engines.is_empty() {
		engines.push(Box::new(TumblingEngine::<Hash128, ByDateTime, RowAccumulator>::new(
			WindowEngineConfig::builder().build(),
		)));
	}
	let types = core.slot_types().to_vec();
	let results = engines[0].apply_settled(
		host,
		buckets,
		&arrival,
		|hash, window_start| (group_of(groups, *hash, window_start.to_order()), store::empty_key()),
		|| RowAccumulator::keyed(kinds),
		|store: &mut dyn StateStore, group: GroupId, acc: &mut RowAccumulator| acc.settle(store, group, &types),
	)?;
	*core.tumbling_engines() = engines;

	let mut inserts = Vec::new();
	let mut updates = Vec::new();
	let mut removes = Vec::new();
	for r in results {
		let Some(group_values) = group_values.get(&r.group).cloned() else {
			return internal_err!("aggregate result for group {:?} has no routed group values", r.group);
		};
		let emit = |mut slot_values: Vec<Value>| {
			let time = match slot_values.pop() {
				Some(Value::DateTime(time)) => time,
				other => panic!("aggregate group {:?}: the event time slot holds {other:?}", r.group),
			};
			EmitRow {
				group_values: group_values.clone(),
				slot_values,
				row_number: r.row_number,
				span: None,
				time: Some(time),
			}
		};
		let pre_values = r.prior.clone().unwrap_or_else(|| r.value.clone());
		match r.kind {
			EmitKind::Insert => inserts.push(emit(r.value)),
			EmitKind::Update => updates.push((emit(pre_values), emit(r.value))),
			EmitKind::Remove => removes.push(emit(pre_values)),
		}
	}
	core.emit_diffs(inserts, updates, removes, changed_at)
}

fn bind(core: &Aggregation, layout: &RowLayout, rows: &[Row]) -> Result<BoundInput, ValueError> {
	core.bind_input(&rows_layout(layout, rows)?)
}

fn route_grouped(
	core: &Aggregation,
	input: &BoundInput,
	rows: &[Row],
	is_add: bool,
	routing: &mut Routing,
) -> Result<(), ValueError> {
	let times = input.times(rows);
	let degenerate = WindowSpan::new(<ByDateTime as Coord>::from_order(0), <ByDateTime as Coord>::from_order(1));
	route_into_buckets(
		core,
		input,
		rows,
		is_add,
		|row_idx| (degenerate, ByDateTime(times.get(row_idx).copied().flatten().unwrap_or_default())),
		routing,
	)
}
