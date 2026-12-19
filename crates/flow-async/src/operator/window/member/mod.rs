// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	common::{WindowKind, WindowSize},
	error::CoreError,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diffs},
	},
	internal_err,
	metrics::heap::DropCounts,
	operator_with::{MemberWith, WithSpan},
	state::timer::{TimerKind, split_member_timer_key},
};
use reifydb_flow::context::FlowContext;
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{error::ValueError, value::duration::Duration};
use tracing::instrument;

use super::{
	apply::{fold_tumbling, forget_member, seal_member},
	operator::WindowOperator,
	rows::BuiltinRows,
};
use crate::{
	operator::{
		OperatorOutput, TargetedDiffs,
		aggregation::accumulator::RowAccumulator,
		host::HostContext,
		state::{
			seal::{coord::Coord, domain::SealDomain, ledger::FiredAt, rule::SealRule},
			store::empty_key,
		},
		window::member::host::on_member,
	},
	timer::Timer,
	window::{
		coord::ByDateTime,
		driver::{
			rows::{WindowDiff, extract_diffs},
			runner::WindowRunner,
		},
		engine::{config::WindowEngineConfig, tumbling::home::SlotHome},
		kind::sliding::fits_slide,
	},
};

mod host;

const MEMBERS_MAX: usize = u8::MAX as usize + 1;

pub struct MemberWindowConfig {
	pub parent_layout: Option<RowLayout>,
	pub operator: OperatorId,
	pub members: Vec<MemberWith>,
	pub group_by: Vec<Expression>,
	pub aggregations: Vec<Expression>,
	pub runtime_context: RuntimeContext,
	pub routines: Routines,
	pub drop: Option<Duration>,
	pub ctx: Arc<FlowContext>,
}

pub struct WindowMember {
	pub state: OperatorId,
	pub kind: WindowKind,
	pub immutable: Option<Duration>,
	pub(crate) runner: Option<WindowRunner<ByDateTime>>,
	pub(crate) seal_span: Option<Duration>,
}

impl WindowMember {
	pub(crate) fn build(
		state: OperatorId,
		kind: WindowKind,
		immutable: Option<Duration>,
		drop: Option<Duration>,
	) -> Result<Self, ValueError> {
		if kind.size().is_some_and(WindowSize::is_slots) {
			return internal_err!("a native window must be sized by duration");
		}
		if let WindowKind::Sliding {
			size,
			slide,
			..
		} = &kind
		{
			let fits = match (size, slide) {
				(WindowSize::Duration(size), WindowSize::Duration(slide)) => fits_slide(*size, *slide),
				_ => false,
			};
			if !fits {
				return internal_err!(
					"a native sliding window needs a duration slide above zero and below its size"
				);
			}
		}
		let seal_span = SealRule::for_window(&kind, drop.unwrap_or_else(Duration::zero))
			.map(|rule| rule.seal_span().duration());
		let runner = match &kind {
			WindowKind::Tumbling {
				size: WindowSize::Duration(size),
			} => Some(WindowRunner::new(
				state,
				*size,
				None,
				seal_span,
				&WindowEngineConfig::builder().build(),
			)),
			WindowKind::Sliding {
				size: WindowSize::Duration(size),
				slide: WindowSize::Duration(slide),
				..
			} => Some(WindowRunner::new(
				state,
				*size,
				Some(*slide),
				seal_span,
				&WindowEngineConfig::builder().build(),
			)),
			WindowKind::Session {
				gap,
			} => Some(WindowRunner::sessions(
				state,
				*gap,
				seal_span,
				&WindowEngineConfig::builder().build(),
			)),
			_ => None,
		};
		Ok(Self {
			state,
			kind,
			immutable,
			runner,
			seal_span,
		})
	}

	pub fn size_duration(&self) -> Option<Duration> {
		self.kind.size().and_then(|size| size.as_duration())
	}

	pub(crate) fn runner(&self) -> Result<&WindowRunner<ByDateTime>, ValueError> {
		match &self.runner {
			Some(runner) => Ok(runner),
			None => internal_err!(
				"a {} window of state {} owns no window runner",
				self.kind.name(),
				self.state.0
			),
		}
	}
}

pub(crate) fn member_windows(
	operator: OperatorId,
	members: &[MemberWith],
	drop: Option<Duration>,
) -> Result<Vec<WindowMember>, ValueError> {
	if members.is_empty() {
		return internal_err!(
			"window {} holds no member, a member list takes at least one tumbling window",
			operator.0
		);
	}
	if members.len() > MEMBERS_MAX {
		return internal_err!(
			"window {} holds {} members, past the {MEMBERS_MAX} members one node can hold",
			operator.0,
			members.len()
		);
	}
	members.iter()
		.enumerate()
		.map(|(index, member)| {
			if member.window.name() != "tumbling" {
				return internal_err!(
					"member {index} holds a {} window, a member list takes tumbling windows only",
					member.window.name()
				);
			}
			let immutable = match member.immutable {
				None => None,
				Some(WithSpan::Duration(span)) => Some(span),
				Some(WithSpan::Slots(count)) => {
					return Err(CoreError::OperatorWithSlotsSpan {
						key: "immutable",
						count,
					}
					.into());
				}
			};
			WindowMember::build(member.state, member.window.clone(), immutable, drop)
		})
		.collect()
}

fn member_index(operator: &WindowOperator, index: usize) -> Result<u8, ValueError> {
	match u8::try_from(index) {
		Ok(index) => Ok(index),
		Err(_) => internal_err!(
			"window {} addressed member {index}, past the {MEMBERS_MAX} members one node can hold",
			operator.core.operator.0
		),
	}
}

#[instrument(name = "flow::operator::window::members", level = "trace", skip_all)]
pub(crate) fn apply_member_engines(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	layout: &RowLayout,
	change: Change,
) -> Result<OperatorOutput, ValueError> {
	let kinds = operator.core.slot_kinds.clone().expect("engine mode requires slot kinds");
	let node = operator.core.operator;
	let (extracted, group_values) = {
		let mut rows = BuiltinRows::new(operator, layout, &change);
		let extracted = extract_diffs(&mut rows);
		(extracted, rows.into_group_values())
	};
	let extracted = extracted?;
	let mut outputs: Vec<Diffs> = Vec::with_capacity(operator.members.len());
	let mut home = operator.slot_home();
	home.preload::<ByDateTime>(
		host,
		extracted.iter().flat_map(WindowDiff::groups).map(|group| (*group, empty_key())),
	)?;
	for index in 0..operator.members.len() {
		let member = operator.member(index)?;
		let state = member.state;
		let routed = member.runner()?.route_extracted(&extracted)?;
		let slot = member_index(operator, index)?;
		let diffs = operator.housed(index, &mut home, |operator| {
			on_member(host, node, state, slot, |store| {
				fold_tumbling(operator, index, store, routed, &group_values, &kinds, change.changed_at)
			})
		})?;
		outputs.push(diffs.into());
	}
	home.flush::<ByDateTime>(host)?;
	Ok(OperatorOutput::targeted(TargetedDiffs::PerMember(outputs), change.changed_at))
}

pub(crate) fn fire_member_timer(
	operator: &mut WindowOperator,
	host: &mut dyn HostContext,
	timer: Timer,
) -> Result<Option<OperatorOutput>, ValueError> {
	let node = operator.core.operator;
	let named = split_member_timer_key(timer.key.as_slice())
		.and_then(|(index, _)| operator.members.get(usize::from(index)).map(|member| (index, member.state)));
	let Some((index, state)) = named else {
		return internal_err!(
			"window {} fired a {:?} timer under key {:?}, which names none of its {} members",
			node.0,
			timer.kind,
			timer.key.as_slice(),
			operator.members.len()
		);
	};
	let fired = FiredAt::of(&timer);
	let mut home = operator.slot_home();
	if timer.kind == TimerKind::Seal && operator.longest_member() == Some(state) {
		seal_other_members(operator, host, &mut home, index)?;
	}
	operator.housed(usize::from(index), &mut home, |operator| {
		on_member(host, node, state, index, |store| match timer.kind {
			TimerKind::ForgetPass => forget_member(operator, usize::from(index), store, fired),
			_ => seal_member(operator, usize::from(index), store, fired),
		})
	})?;
	home.flush::<ByDateTime>(host)?;
	Ok(None)
}

fn seal_other_members(
	operator: &WindowOperator,
	host: &mut dyn HostContext,
	home: &mut SlotHome<RowAccumulator>,
	fired: u8,
) -> Result<(), ValueError> {
	let node = operator.core.operator;
	for (position, member) in operator.members.iter().enumerate() {
		let index = member_index(operator, position)?;
		let Some(seal_span) = member.seal_span else {
			continue;
		};
		if index == fired {
			continue;
		}
		let watermark =
			on_member(host, node, member.state, index, |store| ByDateTime::operator_watermark(store))?;
		home.seal_member_below(member.state, ByDateTime::first_admitted(watermark, seal_span).to_order());
	}
	Ok(())
}

pub(crate) fn total_drops(drops: impl Iterator<Item = DropCounts>) -> Option<DropCounts> {
	drops.reduce(|total, next| DropCounts {
		inserts_past_seal: sum(total.inserts_past_seal, next.inserts_past_seal),
		updates_past_seal: sum(total.updates_past_seal, next.updates_past_seal),
		removes_past_seal: sum(total.removes_past_seal, next.removes_past_seal),
		rows_in_sealed_windows: sum(total.rows_in_sealed_windows, next.rows_in_sealed_windows),
		changes_past_immutable: sum(total.changes_past_immutable, next.changes_past_immutable),
		refused_session_rows: sum(total.refused_session_rows, next.refused_session_rows),
		removes_of_forgotten_distinct: sum(
			total.removes_of_forgotten_distinct,
			next.removes_of_forgotten_distinct,
		),
	})
}

fn sum(total: Option<u64>, next: Option<u64>) -> Option<u64> {
	match (total, next) {
		(None, None) => None,
		(total, next) => Some(total.unwrap_or(0) + next.unwrap_or(0)),
	}
}

#[cfg(test)]
mod tests;
