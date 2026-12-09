// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	interface::change::{Change, Diff},
	state::timer::TimerKind,
};
use reifydb_value::{error::ValueError, util::hash::Hash128};
use tracing::instrument;

use super::{hooks::BuiltinHooks, operator::WindowOperator, rows::BuiltinRows};
use crate::{
	operator::{aggregation::accumulator::RowAccumulator, host::HostContext, state::seal::ledger::FiredAt},
	timer::Timer,
	window::{
		coord::ByDateTime,
		driver::{seal::forget_pass, session::route_session},
		engine::tumbling::TumblingEngine,
	},
};

#[instrument(name = "flow::operator::window::tumbling", level = "trace", skip_all)]
pub fn apply_tumbling_engine(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	layout: &RowLayout,
	change: Change,
) -> Result<Change, ValueError> {
	let kinds = operator.core.slot_kinds.clone().expect("engine mode requires slot kinds");
	let mut runner = operator.runner.take().expect("a tumbling or sliding window owns a window runner");
	let mut rows = BuiltinRows::new(operator, layout, &change);
	let routed = runner.route(&mut rows);
	let group_values = rows.into_group_values();
	let engine_config = operator.engine_config();
	let immutable = operator.immutable();
	let mut engine =
		operator.core.tumbling_engine_slot().take().unwrap_or_else(|| {
			Box::new(TumblingEngine::<Hash128, ByDateTime, RowAccumulator>::new(engine_config))
		});
	let mut hooks = BuiltinHooks::new(&mut operator.core, &kinds, immutable, group_values, change.changed_at);
	let diffs = routed.and_then(|routed| runner.apply(&mut engine, host, routed, &mut hooks));
	*operator.core.tumbling_engine_slot() = Some(engine);
	operator.runner = Some(runner);
	Ok(Change::from_flow(operator.core.operator, change.version, diffs?, change.changed_at))
}

#[instrument(name = "flow::operator::window::session", level = "trace", skip_all)]
pub fn apply_session_engine(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	layout: &RowLayout,
	change: Change,
) -> Result<Change, ValueError> {
	let kinds = operator.core.slot_kinds.clone().expect("engine mode requires slot kinds");
	let mut runner = operator.runner.take().expect("a session window owns a window runner");
	let mut rows = BuiltinRows::sessions(operator, layout, &change);
	let routed = route_session(&mut rows);
	let group_values = rows.into_group_values();
	let engine_config = operator.engine_config();
	let immutable = operator.immutable();
	let mut engine =
		operator.core.tumbling_engine_slot().take().unwrap_or_else(|| {
			Box::new(TumblingEngine::<Hash128, ByDateTime, RowAccumulator>::new(engine_config))
		});
	let mut hooks = BuiltinHooks::new(&mut operator.core, &kinds, immutable, group_values, change.changed_at);
	let diffs = routed.and_then(|rows| runner.apply_session(&mut engine, host, rows, &mut hooks));
	*operator.core.tumbling_engine_slot() = Some(engine);
	operator.runner = Some(runner);
	Ok(Change::from_flow(operator.core.operator, change.version, diffs?, change.changed_at))
}

fn with_engine<T>(
	operator: &mut WindowOperator,
	run: impl FnOnce(&mut TumblingEngine<Hash128, ByDateTime, RowAccumulator>) -> Result<T, ValueError>,
) -> Result<T, ValueError> {
	let config = operator.engine_config();
	let mut engine =
		operator.core.tumbling_engine_slot().take().unwrap_or_else(|| {
			Box::new(TumblingEngine::<Hash128, ByDateTime, RowAccumulator>::new(config))
		});
	let out = run(&mut engine);
	*operator.core.tumbling_engine_slot() = Some(engine);
	out
}

pub fn forget_sealed_groups(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	fired: FiredAt,
) -> Result<(), ValueError> {
	if let Some(mut runner) = operator.runner.take() {
		let forgotten =
			with_engine(operator, |engine| runner.on_timer(engine, host, TimerKind::ForgetPass, fired));
		operator.runner = Some(runner);
		return forgotten;
	}
	if operator.size_duration().is_none() {
		return Ok(());
	}
	let budget = operator.engine_config().due_batch();
	with_engine(operator, |engine| forget_pass(engine, host, fired, budget).map(|_| ()))
}

pub fn seal_session_engines(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	timers: &[Timer],
) -> Result<Vec<Diff>, ValueError> {
	let Some(latest) = timers.iter().max_by_key(|timer| timer.due) else {
		return Ok(Vec::new());
	};
	let Some(mut runner) = operator.runner.take() else {
		return Ok(Vec::new());
	};
	let keys: Vec<&[u8]> = timers.iter().map(|timer| timer.key.as_slice()).collect();
	let sealed = with_engine(operator, |engine| runner.on_session_timers(engine, host, &keys, FiredAt::of(latest)));
	operator.runner = Some(runner);
	sealed?;
	Ok(Vec::new())
}

pub fn seal_engine_windows(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	fired: FiredAt,
) -> Result<Vec<Diff>, ValueError> {
	let Some(mut runner) = operator.runner.take() else {
		return Ok(Vec::new());
	};
	let sealed = with_engine(operator, |engine| runner.on_timer(engine, host, TimerKind::Seal, fired));
	operator.runner = Some(runner);
	sealed?;
	Ok(Vec::new())
}

#[cfg(test)]
mod tests;
