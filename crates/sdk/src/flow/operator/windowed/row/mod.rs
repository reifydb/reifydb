// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod carry;
mod member;
mod mounted;
mod plain;
mod stage;

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_flow_window::{
	driver::{
		rolling::{RollingRunner, RoutedPanes, RowHooks},
		runner::WindowRunner,
		store::WindowStore,
	},
	engine::{
		KeyspaceFamily,
		pane::{PaneEngine, RollingEmit},
		tumbling::{TumblingEngine, home::cell::Outlives, stage::NoCarry},
	},
	meta::NoKey,
	settings::WindowSettings,
	state::seal::{coord::Coord, domain::SealDomain, ledger::FiredAt},
};
use reifydb_model::{
	common::OnEmpty,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::HeapSize,
	state::timer::TimerKind,
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	error::SdkError,
	flow::operator::{
		OperatorMetadata,
		column::{operator::OperatorColumn, row::Row},
		context::{GuestContext, Target},
		parameter::OperatorParameter,
		windowed::{
			member::Scope,
			operator::{Contribution, Emit, WindowedOperator},
			publish::{Emitted, UpdateRow},
			rolling_output,
			row::stage::StageMember,
		},
	},
};

type SealSpan<A> = <<A as WindowedOperator>::Coord as SealDomain>::SealSpan;

pub struct PlainMember<A: Emit> {
	scope: Scope,
	state: OperatorId,
	engine: TumblingEngine<A::GroupKey, A::Coord, A::Accumulator>,
	rolling: Option<RollingMode<A>>,
	runner: Option<WindowRunner<A::Coord>>,
	sessions: bool,
	seal_span: Option<SealSpan<A>>,
	settings: WindowSettings<A::Coord>,
}

struct RollingMode<A: Emit> {
	engine: PaneEngine<A::GroupKey, A::Coord, A::Accumulator>,
	runner: RollingRunner<A::Coord>,
	pane: <A::Coord as Coord>::Span,
	on_empty: OnEmpty,
}

enum RollingInput<A: WindowedOperator> {
	Batch(RoutedPanes<A::GroupKey, A::Coord, Contribution<A>>),
	Timer(TimerKind, FiredAt),
}

type RollingEmits<A> = Vec<RollingEmit<<A as WindowedOperator>::GroupKey, NoKey, <A as WindowedOperator>::Output>>;

pub struct Carry;

pub struct RowDriver<A, S = NoCarry>
where
	A: WindowedOperator,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	S: StageMember<A>,
{
	aggregator: A,
	members: Vec<S::Member>,
	cells: Option<Housing>,
	newest: Option<A::Coord>,
}

struct Housing {
	family: KeyspaceFamily,
	longest: Option<OperatorId>,
	outlives: Option<Outlives>,
}

impl<A> RowDriver<A>
where
	A: Emit + Send + Sync + 'static,
	A::Output: Row,
	A::Output: Clone + StateCodec + HeapSize,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync,
	Contribution<A>: Send + Sync + StateCodec + HeapSize,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	fn rolling_emitted(emits: RollingEmits<A>) -> Emitted<A> {
		let mut emitted: Emitted<A> = (Vec::new(), Vec::new(), Vec::new());
		for emit in emits {
			match (emit.prior, emit.post) {
				(None, Some(post)) => {
					emitted.0.push((RowNumber(post.row_number), post.first_time, post.last_value))
				}
				(Some(prior), Some(post)) => emitted.1.push((
					RowNumber(post.row_number),
					prior.first_time,
					post.first_time,
					Some(prior.last_value),
					post.last_value,
				)),
				(Some(prior), None) => emitted.2.push((
					RowNumber(prior.row_number),
					prior.first_time,
					prior.last_value,
				)),
				(None, None) => {}
			}
		}
		emitted
	}

	fn run_rolling(
		aggregator: &A,
		mode: &mut RollingMode<A>,
		settings: &WindowSettings<A::Coord>,
		store: &mut dyn WindowStore,
		input: RollingInput<A>,
	) -> Result<Emitted<A>, SdkError> {
		let pane = mode.pane;
		let new_accumulator = || aggregator.new_accumulator(settings);
		let finalize = |group: &A::GroupKey, newest: A::Coord, accumulator: &A::Accumulator| {
			rolling_output(aggregator, settings, pane, group, newest, accumulator)
		};
		let empty = |prior: &A::Output| -> Result<Option<A::Output>, ValueError> {
			Ok(aggregator.carry_empty(prior))
		};
		let key = |_: &A::GroupKey| -> Result<NoKey, ValueError> { Ok(NoKey) };
		let mut hooks = RowHooks {
			new_accumulator: &new_accumulator,
			key: Some(&key),
			finalize: &finalize,
			on_empty: mode.on_empty,
			empty: &empty,
		};
		let emits = match input {
			RollingInput::Batch(routed) => {
				mode.runner.apply(&mut mode.engine, store, routed, &mut hooks)?
			}
			RollingInput::Timer(kind, fired) => {
				hooks.key = None;
				mode.runner.on_timer(&mut mode.engine, store, kind, fired, &mut hooks)?
			}
		};
		Ok(Self::rolling_emitted(emits))
	}
}

impl<A, S> RowDriver<A, S>
where
	A: WindowedOperator,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	S: StageMember<A>,
{
	#[inline]
	fn emit_batches(
		ctx: &mut impl GuestContext,
		target: Target,
		inserts: &[(RowNumber, DateTime, A::Output)],
		updates: &[UpdateRow<A>],
		removes: &[(RowNumber, DateTime, A::Output)],
	) -> Result<(), SdkError> {
		let row_numbers: Vec<RowNumber> = inserts.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = inserts.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_insert(target, inserts.iter().map(|(.., data)| data), &row_numbers, &times)?;
		let row_numbers: Vec<RowNumber> = updates.iter().map(|(rn, ..)| *rn).collect();
		let pre_times: Vec<DateTime> = updates.iter().map(|(_, time, ..)| *time).collect();
		let post_times: Vec<DateTime> = updates.iter().map(|(_, _, time, ..)| *time).collect();
		ctx.emit_update(
			target,
			updates.iter().map(|(.., pre, post)| pre.as_ref().unwrap_or(post)),
			updates.iter().map(|(.., post)| post),
			&row_numbers,
			&pre_times,
			&post_times,
		)?;
		let row_numbers: Vec<RowNumber> = removes.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = removes.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_remove(target, removes.iter().map(|(.., data)| data), &row_numbers, &times)?;
		Ok(())
	}
}

impl<A, S> OperatorMetadata for RowDriver<A, S>
where
	A: WindowedOperator + 'static,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	S: StageMember<A>,
{
	const NAME: &'static str = A::NAME;
	const VERSION: &'static str = A::VERSION;
	const DESCRIPTION: &'static str = A::DESCRIPTION;
	const PARAMETERS: &'static [OperatorParameter] = A::PARAMETERS;
	const INPUT_COLUMNS: &'static [OperatorColumn] = A::INPUT_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = A::OUTPUT_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = A::CAPABILITIES;
}

#[cfg(test)]
mod tests;
