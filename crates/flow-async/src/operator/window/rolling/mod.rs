// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::aggregate::SlotKind;
use reifydb_flow_window::{
	accumulator::WindowAccumulator,
	coord::ByDateTime,
	driver::rolling::{RollingRunner, RowHooks, route_rolling},
	engine::{
		daba::Merge,
		pane::{PaneEngine, PaneSpans, RollingEmit},
	},
	state::seal::ledger::FiredAt,
};
use reifydb_model::{
	common::OnEmpty,
	interface::change::{Change, Diff},
	internal_err,
	key::operator::state::group::GroupId,
	state::timer::TimerKind,
};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{Value, datetime::DateTime, duration::Duration, row_number::RowNumber, value_type::ValueType},
};
use tracing::{Span, instrument};

use super::{operator::WindowOperator, rows::BuiltinRows};
use crate::operator::{
	aggregation::{accumulator::RowAccumulator, core::EmitRow},
	host::HostContext,
};

pub(crate) type NativePaneEngine = PaneEngine<Hash128, ByDateTime, RowAccumulator>;

type NativeEmit = RollingEmit<Hash128, Vec<Value>, Vec<Value>>;

pub(crate) struct BuiltinRolling {
	pub(crate) runner: RollingRunner<ByDateTime>,
	engine: NativePaneEngine,
}

pub(crate) fn rolling_runs_on_running_total(kinds: &[SlotKind]) -> bool {
	kinds.iter().all(|kind| {
		matches!(
			kind,
			SlotKind::Count { .. }
				| SlotKind::Sum | SlotKind::Avg
				| SlotKind::WindowStart | SlotKind::WindowEnd
				| SlotKind::WindowDuration | SlotKind::Digest { .. }
		)
	})
}

fn rolling_spans(operator: &WindowOperator) -> PaneSpans<Duration> {
	let drop_span = operator.drop_span().unwrap_or_else(Duration::zero);
	PaneSpans {
		size: operator.size_duration().unwrap_or_default(),
		lag: operator.rolling_lag(),
		drop: drop_span,
		retract: operator.immutable().unwrap_or(drop_span),
	}
}

fn rolling_parts<'o>(operator: &'o mut WindowOperator, kinds: &[SlotKind]) -> &'o mut BuiltinRolling {
	let spans = rolling_spans(operator);
	let runner = RollingRunner::new(operator.core.operator, spans.size, spans.lag, operator.rolling_pane());
	operator.rolling_slot().get_or_insert_with(|| {
		Box::new(BuiltinRolling {
			runner,
			engine: if rolling_runs_on_running_total(kinds) {
				NativePaneEngine::running(spans)
			} else {
				NativePaneEngine::queue(spans, Merge::of())
			},
		})
	})
}

fn finalize_rolling(_group: &Hash128, _newest: ByDateTime, accumulator: &RowAccumulator) -> Option<Vec<Value>> {
	accumulator.finalize()
}

fn group_key(group_values: &HashMap<Hash128, Vec<Value>>, group: &Hash128) -> Result<Vec<Value>, ValueError> {
	match group_values.get(group) {
		Some(values) => Ok(values.clone()),
		None => internal_err!("a rolling group {group:?} was published without its group values"),
	}
}

fn zero_rolling(
	kinds: &[SlotKind],
	types: &[Option<ValueType>],
	prior: &[Value],
) -> Result<Option<Vec<Value>>, ValueError> {
	if kinds.len() != prior.len() {
		return internal_err!("a rolling row holds {} slots but the window has {}", prior.len(), kinds.len());
	}
	let mut zero = Vec::with_capacity(prior.len());
	for (slot, (kind, value)) in kinds.iter().zip(prior).enumerate() {
		zero.push(match kind {
			SlotKind::Count {
				..
			} => Value::Int64(0),
			SlotKind::Sum => {
				let declared = types.get(slot).cloned().flatten().unwrap_or_else(|| value.get_type());
				match Value::zero_of(&declared) {
					Some(zero) => zero,
					None => {
						return internal_err!(
							"a rolling sum slot of type {declared:?} has no zero"
						);
					}
				}
			}
			SlotKind::WindowLast => value.clone(),
			_ => Value::none(),
		});
	}
	Ok((zero != prior).then_some(zero))
}

fn on_empty_of(operator: &WindowOperator) -> OnEmpty {
	match operator.rolling_on_empty() {
		OnEmpty::Zero => OnEmpty::Zero,
		OnEmpty::Remove | OnEmpty::Carry => OnEmpty::Remove,
	}
}

#[instrument(name = "flow::operator::window::rolling", level = "trace", skip_all)]
pub fn apply_rolling_engine(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	layout: &RowLayout,
	change: Change,
) -> Result<Change, ValueError> {
	let kinds = operator.core.slot_kinds.clone().expect("engine mode requires slot kinds");
	let pane = operator.rolling_pane();
	let (routed, group_values) = {
		let mut rows = BuiltinRows::rolling(operator, layout, &change, pane);
		let routed = route_rolling(&mut rows, pane, &|hash: &Hash128| GroupId::window(*hash, 0))?;
		(routed, rows.into_group_values())
	};
	if routed.is_empty() && host.batch_place().is_whole() {
		return Ok(Change::from_flow(operator.core.operator, change.version, Vec::new(), change.changed_at));
	}
	let types = operator.core.slot_types().to_vec();
	let empty = |prior: &Vec<Value>| zero_rolling(&kinds, &types, prior);
	let key = |group: &Hash128| group_key(&group_values, group);
	let new_accumulator = || RowAccumulator::new(&kinds, None);
	let mut hooks = RowHooks {
		new_accumulator: &new_accumulator,
		key: Some(&key),
		finalize: &finalize_rolling,
		on_empty: on_empty_of(operator),
		empty: &empty,
	};
	let parts = rolling_parts(operator, &kinds);
	let emits = parts.runner.apply(&mut parts.engine, host, routed, &mut hooks)?;
	let diffs = rolling_diffs(operator, emits, change.changed_at)?;
	Ok(Change::from_flow(operator.core.operator, change.version, diffs, change.changed_at))
}

#[tracing::instrument(name = "flow::window::seal_rolling", level = "debug", skip_all, fields(operator = operator.core.operator.0, aged_out = tracing::field::Empty))]
pub fn seal_rolling_engine(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	fired: FiredAt,
	kind: TimerKind,
) -> Result<Vec<Diff>, ValueError> {
	let Some(size) = operator.size_duration() else {
		return Ok(Vec::new());
	};
	if size.is_zero() {
		return Ok(Vec::new());
	}
	let kinds = operator.core.slot_kinds.clone().expect("engine mode requires slot kinds");
	let types = operator.core.slot_types().to_vec();
	let empty = |prior: &Vec<Value>| zero_rolling(&kinds, &types, prior);
	let new_accumulator = || RowAccumulator::new(&kinds, None);
	let mut hooks = RowHooks {
		new_accumulator: &new_accumulator,
		key: None,
		finalize: &finalize_rolling,
		on_empty: on_empty_of(operator),
		empty: &empty,
	};
	let parts = rolling_parts(operator, &kinds);
	let emits = parts.runner.on_timer(&mut parts.engine, host, kind, fired, &mut hooks)?;
	Span::current().record("aged_out", emits.len());
	rolling_diffs(operator, emits, fired.at())
}

fn emit_row(published: &RowNumber, group_values: Vec<Value>, last_value: Vec<Value>, time: DateTime) -> EmitRow {
	EmitRow {
		group_values,
		slot_values: last_value,
		row_number: *published,
		span: None,
		time: Some(time),
	}
}

fn rolling_diffs(
	operator: &mut WindowOperator,
	emits: Vec<NativeEmit>,
	changed_at: DateTime,
) -> Result<Vec<Diff>, ValueError> {
	let mut inserts = Vec::new();
	let mut updates = Vec::new();
	let mut removes = Vec::new();
	for emit in emits {
		match (emit.prior, emit.post) {
			(None, Some(post)) => inserts.push(emit_row(
				&RowNumber(post.row_number),
				post.key,
				post.last_value,
				post.first_time,
			)),
			(Some(prior), Some(post)) => updates.push((
				emit_row(&RowNumber(prior.row_number), prior.key, prior.last_value, prior.first_time),
				emit_row(&RowNumber(post.row_number), post.key, post.last_value, post.first_time),
			)),
			(Some(prior), None) => removes.push(emit_row(
				&RowNumber(prior.row_number),
				prior.key,
				prior.last_value,
				prior.first_time,
			)),
			(None, None) => {}
		}
	}
	operator.core.emit_diffs(inserts, updates, removes, changed_at)
}

#[cfg(test)]
mod tests;
