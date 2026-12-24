// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, slice, sync::Arc};

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::{aggregate::AggregateContext, context::FlowContext, operator::source::decode_change};
use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	internal_err,
	metrics::heap::{DropCounts, OperatorSample},
	state::timer::TimerKind,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{error::ValueError, util::hash::Hash128, value::duration::Duration};

use super::{
	apply::{
		apply_session_engine, apply_tumbling_engine, forget_sealed_groups, seal_engine_windows,
		seal_session_engines,
	},
	member::{
		MemberWindowConfig, WindowMember, apply_member_engines, fire_member_timer, member_windows, total_drops,
	},
	rolling::{BuiltinRolling, apply_rolling_engine, seal_rolling_engine},
};
use crate::{
	operator::{
		DERIVED_SYSTEM_COLUMNS, HostOperator, OperatorOutput,
		aggregation::{accumulator::RowAccumulator, core::Aggregation},
		host::HostContext,
		state::seal::ledger::FiredAt,
	},
	timer::Timer,
	window::{
		coord::ByDateTime,
		driver::runner::WindowRunner,
		engine::{
			KeyspaceFamily,
			config::WindowEngineConfig,
			tumbling::{
				TumblingEngine,
				home::{
					SlotHome,
					cell::{Outlives, outlives},
				},
			},
		},
	},
};

const CAPABILITIES: &[OperatorCapability] = OperatorCapability::STANDARD;

pub struct WindowConfig {
	pub parent_layout: Option<RowLayout>,
	pub operator: OperatorId,
	pub kind: WindowKind,
	pub group_by: Vec<Expression>,
	pub aggregations: Vec<Expression>,
	pub runtime_context: RuntimeContext,
	pub routines: Routines,
	pub drop: Option<Duration>,
	pub immutable: Option<Duration>,
	pub ctx: Arc<FlowContext>,
}

pub struct WindowOperator {
	pub core: Aggregation,
	pub drop: Option<Duration>,
	rolling: Option<Box<BuiltinRolling>>,
	pub(crate) members: Vec<WindowMember>,
	merged: bool,
	outlives: Option<Outlives>,
	input_layout: Option<RowLayout>,
}

fn member_outlives(members: &[WindowMember]) -> Option<Outlives> {
	let sized = |member: &WindowMember| match member.kind.size() {
		Some(WindowSize::Duration(size)) => Some(*size),
		_ => None,
	};
	let longest =
		members.iter().filter(|member| member.seal_span.is_some()).max_by_key(|member| member.seal_span)?;
	Some(outlives::<ByDateTime>(
		sized(longest)?,
		members.iter().filter_map(|member| sized(member).map(|size| (member.state, size))).collect(),
	))
}

impl WindowOperator {
	pub fn new(config: WindowConfig) -> Result<Self, ValueError> {
		let input_layout = config.parent_layout.clone();
		let core = Aggregation::new(
			config.operator,
			config.parent_layout,
			config.group_by,
			config.aggregations,
			config.routines,
			config.runtime_context,
			AggregateContext::Windowed,
			config.ctx,
		)?;
		let member = WindowMember::build(config.operator, config.kind, config.immutable, config.drop)?;
		Self::assemble(core, vec![member], false, config.drop, input_layout)
	}

	pub fn merged(config: MemberWindowConfig) -> Result<Self, ValueError> {
		let members = member_windows(config.operator, &config.members, config.drop)?;
		let input_layout = config.parent_layout.clone();
		let core = Aggregation::new(
			config.operator,
			config.parent_layout,
			config.group_by,
			config.aggregations,
			config.routines,
			config.runtime_context,
			AggregateContext::Windowed,
			config.ctx,
		)?;
		Self::assemble(core, members, true, config.drop, input_layout)
	}

	fn assemble(
		mut core: Aggregation,
		members: Vec<WindowMember>,
		merged: bool,
		drop: Option<Duration>,
		input_layout: Option<RowLayout>,
	) -> Result<Self, ValueError> {
		let engines = core.tumbling_engines();
		engines.extend(members.iter().map(|_| {
			Box::new(TumblingEngine::<Hash128, ByDateTime, RowAccumulator>::new(
				WindowEngineConfig::builder().build(),
			))
		}));
		let engines = engines.len();
		if members.is_empty() || engines != members.len() {
			return internal_err!(
				"window {} holds {} members but {} engines",
				core.operator.0,
				members.len(),
				engines
			);
		}
		let outlives = match merged && members.len() >= 2 {
			true => member_outlives(&members),
			false => None,
		};
		Ok(Self {
			core,
			drop,
			rolling: None,
			members,
			merged,
			outlives,
			input_layout,
		})
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.input_layout = input_layout;
		self
	}

	fn apply_rows(
		&mut self,
		host: &mut dyn HostContext,
		layout: &RowLayout,
		change: Change,
	) -> Result<OperatorOutput, ValueError> {
		self.core.statement = StatementContext {
			time: change.changed_at,
		};
		if self.merged {
			return apply_member_engines(self, host, layout, change);
		}
		let out = match self.kind() {
			WindowKind::Tumbling {
				..
			} => apply_tumbling_engine(self, host, layout, change),
			WindowKind::Sliding {
				..
			} => apply_tumbling_engine(self, host, layout, change),
			WindowKind::Rolling {
				..
			} => apply_rolling_engine(self, host, layout, change),
			WindowKind::Session {
				..
			} => apply_session_engine(self, host, layout, change),
		}?;
		Ok(out.into())
	}

	pub(crate) fn rolling_slot(&mut self) -> &mut Option<Box<BuiltinRolling>> {
		&mut self.rolling
	}

	pub(crate) fn engine_config(&self) -> WindowEngineConfig {
		WindowEngineConfig::builder().build()
	}

	pub(crate) fn member(&self, index: usize) -> Result<&WindowMember, ValueError> {
		match self.members.get(index) {
			Some(member) => Ok(member),
			None => internal_err!("window {} has no member {index}", self.core.operator.0),
		}
	}

	pub(crate) fn with_member_engine<T>(
		&mut self,
		index: usize,
		run: impl FnOnce(
			&mut Aggregation,
			&mut WindowMember,
			&mut TumblingEngine<Hash128, ByDateTime, RowAccumulator>,
		) -> Result<T, ValueError>,
	) -> Result<T, ValueError> {
		let mut engines = take(self.core.tumbling_engines());
		let out = match (self.members.get_mut(index), engines.get_mut(index)) {
			(Some(member), Some(engine)) => run(&mut self.core, member, engine),
			_ => internal_err!("window {} has no member {index}", self.core.operator.0),
		};
		*self.core.tumbling_engines() = engines;
		out
	}

	pub(crate) fn longest_member(&self) -> Option<OperatorId> {
		self.members
			.iter()
			.filter_map(|member| member.seal_span.map(|span| (span, member.state)))
			.max_by_key(|(span, _)| *span)
			.map(|(_, state)| state)
	}

	pub(crate) fn slot_home(&self) -> SlotHome<RowAccumulator> {
		match self.merged && self.members.len() >= 2 {
			true => SlotHome::cell(KeyspaceFamily::Host, self.longest_member())
				.with_outlives(self.outlives.clone()),
			false => SlotHome::default(),
		}
	}

	pub(crate) fn housed<T>(
		&mut self,
		index: usize,
		home: &mut SlotHome<RowAccumulator>,
		work: impl FnOnce(&mut Self) -> Result<T, ValueError>,
	) -> Result<T, ValueError> {
		home.seat(self.member(index)?.state);
		self.member_engine(index)?.swap_home(home);
		let out = work(self);
		self.member_engine(index)?.swap_home(home);
		out
	}

	fn member_engine(
		&mut self,
		index: usize,
	) -> Result<&mut TumblingEngine<Hash128, ByDateTime, RowAccumulator>, ValueError> {
		let operator = self.core.operator;
		match self.core.tumbling_engines().get_mut(index) {
			Some(engine) => Ok(engine),
			None => internal_err!("window {} has no engine for member {index}", operator.0),
		}
	}

	pub fn kind(&self) -> &WindowKind {
		&self.members[0].kind
	}

	pub fn drop_span(&self) -> Option<Duration> {
		self.drop
	}

	pub fn immutable(&self) -> Option<Duration> {
		self.members[0].immutable
	}

	pub fn size_duration(&self) -> Option<Duration> {
		self.members[0].size_duration()
	}

	pub fn rolling_pane(&self) -> Option<Duration> {
		match self.kind() {
			WindowKind::Rolling {
				size: WindowSize::Duration(_),
				pane: Some(pane),
				..
			} if !pane.is_zero() => Some(*pane),
			_ => None,
		}
	}

	pub fn rolling_on_empty(&self) -> OnEmpty {
		match self.kind() {
			WindowKind::Rolling {
				on_empty,
				..
			} => *on_empty,
			_ => OnEmpty::Remove,
		}
	}

	pub fn rolling_lag(&self) -> Duration {
		match self.kind() {
			WindowKind::Rolling {
				lag: Some(lag),
				..
			} => *lag,
			_ => Duration::default(),
		}
	}
}

impl HostOperator for WindowOperator {
	fn id(&self) -> OperatorId {
		self.core.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		CAPABILITIES
	}

	fn sample(&self) -> Option<OperatorSample> {
		let windowed = total_drops(
			self.members.iter().filter_map(|member| member.runner.as_ref()).map(WindowRunner::drops),
		);
		let rolling = self.rolling.as_ref().map(|rolling| rolling.runner.drops());
		let drops = match (windowed, rolling) {
			(Some(windowed), _) => windowed,
			(None, Some(rolling)) => rolling,
			(None, None) => DropCounts::default(),
		};
		Some(OperatorSample::default().with_drops(drops))
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let empty = RowLayout::empty();
		let input = match &self.input_layout {
			Some(layout) => layout,
			None if change.diffs.is_empty() => &empty,
			None => return internal_err!("window {} has no input layout", self.core.operator.0),
		};
		let (layout, change) = decode_change(host, input, change)?;
		self.apply_rows(host, &layout, change)
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<OperatorOutput>, ValueError> {
		if self.merged {
			return fire_member_timer(self, host, timer);
		}
		let fired = FiredAt::of(&timer);
		if timer.kind == TimerKind::ForgetPass {
			forget_sealed_groups(self, host, fired)?;
			return Ok(None);
		}
		let diffs = match self.kind() {
			WindowKind::Tumbling {
				..
			}
			| WindowKind::Sliding {
				..
			} => seal_engine_windows(self, host, fired)?,
			WindowKind::Rolling {
				size: WindowSize::Duration(_),
				..
			} => seal_rolling_engine(self, host, fired, timer.kind)?,
			WindowKind::Session {
				..
			} => seal_session_engines(self, host, slice::from_ref(&timer))?,
			_ => vec![],
		};

		if diffs.is_empty() {
			Ok(None)
		} else {
			Ok(Some(OperatorOutput::all(diffs, timer.due)))
		}
	}

	fn batches_timers(&self) -> bool {
		!self.merged && matches!(self.kind(), WindowKind::Session { .. })
	}

	fn on_timers(
		&mut self,
		host: &mut dyn HostContext,
		timers: Vec<Timer>,
	) -> Result<Vec<Option<OperatorOutput>>, ValueError> {
		if !self.batches_timers() || timers.iter().any(|timer| timer.kind != TimerKind::Seal) {
			return internal_err!("operator {} batches only session seal timers", self.core.operator.0);
		}
		let diffs = seal_session_engines(self, host, &timers)?;
		let mut outputs: Vec<Option<OperatorOutput>> = timers.iter().map(|_| None).collect();
		if !diffs.is_empty()
			&& let (Some(slot), Some(latest)) =
				(outputs.last_mut(), timers.iter().map(|timer| timer.due).max())
		{
			*slot = Some(OperatorOutput::all(diffs, latest));
		}
		Ok(outputs)
	}

	fn seal_span(&self) -> Option<Duration> {
		self.members.iter().filter_map(|member| member.seal_span).max()
	}

	fn member_states(&self) -> Vec<OperatorId> {
		match self.merged {
			true => self.members.iter().map(|member| member.state).collect(),
			false => Vec::new(),
		}
	}

	fn member_seal_spans(&self) -> Vec<Option<Duration>> {
		match self.merged {
			true => self.members.iter().map(|member| member.seal_span).collect(),
			false => Vec::new(),
		}
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(Some(self.core.output_layout.clone().with_system_columns(DERIVED_SYSTEM_COLUMNS)?))
	}
}
