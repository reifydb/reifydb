// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
use std::collections::HashMap;

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::aggregate::SlotKind;
use reifydb_flow_window::{
	coord::ByDateTime,
	driver::{seal::forget_pass, session::route_session, store::WindowStore},
	engine::tumbling::RoutedWindows,
	state::seal::ledger::FiredAt,
	timer::Timer,
};
use reifydb_model::{
	interface::change::{Change, Diff},
	state::timer::TimerKind,
};
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{Value, datetime::DateTime},
};
use tracing::instrument;

use super::{hooks::BuiltinHooks, operator::WindowOperator, rows::BuiltinRows};
use crate::operator::{aggregation::accumulator::SlotContributions, host::HostContext};

#[instrument(name = "flow::operator::window::tumbling", level = "trace", skip_all)]
pub fn apply_tumbling_engine(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	layout: &RowLayout,
	change: Change,
) -> Result<Change, ValueError> {
	let kinds = operator.core.slot_kinds.clone().expect("engine mode requires slot kinds");
	let (routed, group_values) = {
		let runner =
			operator.members[0].runner.as_ref().expect("a tumbling or sliding window owns a window runner");
		let mut rows = BuiltinRows::new(operator, layout, &change);
		let routed = runner.route(&mut rows);
		(routed, rows.into_group_values())
	};
	let diffs = routed
		.and_then(|routed| fold_tumbling(operator, 0, host, routed, &group_values, &kinds, change.changed_at));
	Ok(Change::from_flow(operator.core.operator, change.version, diffs?, change.changed_at))
}

pub(crate) fn fold_tumbling(
	operator: &mut WindowOperator,
	index: usize,
	store: &mut dyn WindowStore,
	routed: RoutedWindows<Hash128, ByDateTime, SlotContributions>,
	group_values: &HashMap<Hash128, Vec<Value>>,
	kinds: &[SlotKind],
	changed_at: DateTime,
) -> Result<Vec<Diff>, ValueError> {
	operator.with_member_engine(index, |core, member, engine| {
		let immutable = member.immutable;
		let runner = member.runner.as_mut().expect("a tumbling or sliding window owns a window runner");
		let mut hooks = BuiltinHooks::shared(core, kinds, immutable, group_values, changed_at);
		runner.apply(engine, store, routed, &mut hooks)
	})
}

#[instrument(name = "flow::operator::window::session", level = "trace", skip_all)]
pub fn apply_session_engine(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	layout: &RowLayout,
	change: Change,
) -> Result<Change, ValueError> {
	let kinds = operator.core.slot_kinds.clone().expect("engine mode requires slot kinds");
	let (routed, group_values) = {
		let mut rows = BuiltinRows::sessions(operator, layout, &change);
		let routed = route_session(&mut rows);
		(routed, rows.into_group_values())
	};
	let diffs = routed.and_then(|rows| {
		operator.with_member_engine(0, |core, member, engine| {
			let immutable = member.immutable;
			let runner = member.runner.as_mut().expect("a session window owns a window runner");
			let mut hooks = BuiltinHooks::new(core, &kinds, immutable, group_values, change.changed_at);
			runner.apply_session(engine, host, rows, &mut hooks)
		})
	});
	Ok(Change::from_flow(operator.core.operator, change.version, diffs?, change.changed_at))
}

pub fn forget_sealed_groups(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	fired: FiredAt,
) -> Result<(), ValueError> {
	forget_member(operator, 0, host, fired)
}

pub(crate) fn forget_member(
	operator: &mut WindowOperator,
	index: usize,
	store: &mut dyn WindowStore,
	fired: FiredAt,
) -> Result<(), ValueError> {
	let budget = operator.engine_config().due_batch();
	operator.with_member_engine(index, |_, member, engine| {
		let sized = member.size_duration().is_some();
		match member.runner.as_mut() {
			Some(runner) => runner.on_timer(engine, store, TimerKind::ForgetPass, fired),
			None if !sized => Ok(()),
			None => forget_pass(engine, store, fired, budget).map(|_| ()),
		}
	})
}

pub fn seal_session_engines(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	timers: &[Timer],
) -> Result<Vec<Diff>, ValueError> {
	let Some(latest) = timers.iter().max_by_key(|timer| timer.due) else {
		return Ok(Vec::new());
	};
	let keys: Vec<&[u8]> = timers.iter().map(|timer| timer.key.as_slice()).collect();
	operator.with_member_engine(0, |_, member, engine| match member.runner.as_mut() {
		Some(runner) => runner.on_session_timers(engine, host, &keys, FiredAt::of(latest)),
		None => Ok(()),
	})?;
	Ok(Vec::new())
}

pub fn seal_engine_windows(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	fired: FiredAt,
) -> Result<Vec<Diff>, ValueError> {
	seal_member(operator, 0, host, fired)?;
	Ok(Vec::new())
}

pub(crate) fn seal_member(
	operator: &mut WindowOperator,
	index: usize,
	store: &mut dyn WindowStore,
	fired: FiredAt,
) -> Result<(), ValueError> {
	operator.with_member_engine(index, |_, member, engine| match member.runner.as_mut() {
		Some(runner) => runner.on_timer(engine, store, TimerKind::Seal, fired),
		None => Ok(()),
	})
}

#[cfg(test)]
mod tests;
