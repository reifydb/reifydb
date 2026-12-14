// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, mem::take};

use reifydb_codec::{
	key::encoded::{EncodedKey, IntoEncodedKey},
	row::operator::state::StateCodec,
};
use reifydb_core::{
	common::{WindowNeeds, WindowRequirements},
	error::CoreError,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::{HeapSize, OperatorSample},
	operator_with::ApplyWith,
};
use reifydb_flow_async::{
	operator::state::seal::{coord::Coord, domain::SealDomain},
	window::{
		accumulator::AccumulatorOp,
		driver::carry::CarryRunner,
		engine::{
			EmitKind, WindowResult, config::TumblingCarryConfig, tumbling::TumblingBuckets,
			tumbling_carry::TumblingCarryEngine,
		},
		settings::WindowSettings,
		span::{WindowSpan, window_row_key},
	},
};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	value::{datetime::DateTime, diff_type::DiffType, row_number::RowNumber},
};
use tracing::instrument;

use crate::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::{operator::OperatorColumn, row::Row},
		context::{GuestContext, Target, Windowed},
		timer::Timer,
		view::{ChangeView, DiffView},
		windowed::{
			Routing, all_rows, fired_at,
			member::{Scope, fired_member, member_windows, total_drops},
			operator::{CarryEmit, Contribution, Contributions, Extracted, WindowedOperator, extract_rows},
			window_engine_config,
		},
	},
};

type CarryEngine<A> = TumblingCarryEngine<
	<A as WindowedOperator>::GroupKey,
	<A as WindowedOperator>::Coord,
	<A as WindowedOperator>::Accumulator,
	<A as CarryEmit>::Carry,
	<A as WindowedOperator>::Output,
>;
type Buckets<A> = TumblingBuckets<<A as WindowedOperator>::GroupKey, <A as WindowedOperator>::Coord, Contributions<A>>;
type Routed<A> = Routing<<A as WindowedOperator>::GroupKey, <A as WindowedOperator>::Coord, Contributions<A>>;
type WindowResults<A> = Vec<
	WindowResult<
		<A as WindowedOperator>::GroupKey,
		<A as WindowedOperator>::Coord,
		<A as WindowedOperator>::Output,
	>,
>;

type Extracts<A> = Vec<(AccumulatorOp, Extracted<A>)>;
type Rows<A> = Vec<(RowNumber, DateTime, <A as WindowedOperator>::Output)>;
type Updates<A> = Vec<(RowNumber, DateTime, Option<<A as WindowedOperator>::Output>, <A as WindowedOperator>::Output)>;
type SealSpan<A> = <<A as WindowedOperator>::Coord as SealDomain>::SealSpan;
type IdleForget<A> = <<A as WindowedOperator>::Coord as Coord>::Span;

pub struct CarryDriver<A>
where
	A: CarryEmit,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	aggregator: A,
	members: Vec<CarryMember<A>>,
}

struct CarryMember<A: CarryEmit> {
	scope: Scope,
	engine: CarryEngine<A>,
	runner: CarryRunner<A::Coord>,
	settings: WindowSettings<A::Coord>,
}

struct CarryWindow<A: CarryEmit> {
	scope: Scope,
	idle_forget: Option<IdleForget<A>>,
	seal_span: Option<SealSpan<A>>,
	settings: WindowSettings<A::Coord>,
}

impl<A: CarryEmit> CarryWindow<A> {
	fn read(scope: Scope, with: &ApplyWith) -> Result<Self, SdkError> {
		let idle_forget = <A::Coord as SealDomain>::idle_forget_of(with)?;
		with.require_window("tumbling")?;
		Ok(Self {
			scope,
			idle_forget,
			seal_span: <A::Coord as SealDomain>::seal_span_of(with)?,
			settings: <A::Coord as SealDomain>::window_settings_of(with)?,
		})
	}
}

impl<A> CarryDriver<A>
where
	A: CarryEmit,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	fn row_key(group: &A::GroupKey, window_start: A::Coord) -> EncodedKey {
		window_row_key(group.into_encoded_key(), window_start)
	}

	#[instrument(name = "flow::operator::tumbling::route", level = "trace", skip_all, fields(operator = A::NAME))]
	fn extract(
		aggregator: &A,
		ctx: &mut impl GuestContext,
		change: &impl ChangeView,
	) -> Result<Extracts<A>, SdkError> {
		let mut extracts: Extracts<A> = Vec::new();
		let mut push = |op: AccumulatorOp, rows: Vec<Extracted<A>>| {
			extracts.extend(rows.into_iter().map(|row| (op, row)));
		};
		for di in 0..change.diff_count() {
			let Some(diff) = change.diff(di) else {
				continue;
			};
			match diff.kind() {
				DiffType::Insert => {
					if let Some(cols) = diff.post() {
						push(
							AccumulatorOp::Add,
							extract_rows(aggregator, ctx, &cols, &all_rows(&cols))?,
						);
					}
				}
				DiffType::Update => {
					if let (Some(pre), Some(post)) = (diff.pre(), diff.post()) {
						let before = extract_rows(aggregator, ctx, &pre, &all_rows(&pre))?;
						let after = extract_rows(aggregator, ctx, &post, &all_rows(&post))?;
						push(AccumulatorOp::Remove, before);
						push(AccumulatorOp::Add, after);
					}
				}
				DiffType::Remove => {
					if let Some(cols) = diff.pre() {
						push(
							AccumulatorOp::Remove,
							extract_rows(aggregator, ctx, &cols, &all_rows(&cols))?,
						);
					}
				}
			}
		}
		Ok(extracts)
	}

	#[inline]
	#[instrument(name = "flow::operator::tumbling::emit", level = "trace", skip_all, fields(operator = A::NAME))]
	fn emit_batches(
		ctx: &mut impl GuestContext,
		target: Target,
		inserts: &[(RowNumber, DateTime, A::Output)],
		updates: &[(RowNumber, DateTime, Option<A::Output>, A::Output)],
		removes: &[(RowNumber, DateTime, A::Output)],
	) -> Result<(), SdkError> {
		let row_numbers: Vec<RowNumber> = inserts.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = inserts.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_insert(target, inserts.iter().map(|(.., data)| data), &row_numbers, &times)?;
		let row_numbers: Vec<RowNumber> = updates.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = updates.iter().map(|(_, time, ..)| *time).collect();
		ctx.emit_update(
			target,
			updates.iter().map(|(.., pre, post)| pre.as_ref().unwrap_or(post)),
			updates.iter().map(|(.., post)| post),
			&row_numbers,
			&times,
			&times,
		)?;
		let row_numbers: Vec<RowNumber> = removes.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = removes.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_remove(target, removes.iter().map(|(.., data)| data), &row_numbers, &times)?;
		Ok(())
	}
}

impl<A> CarryMember<A>
where
	A: CarryEmit + Send + Sync + 'static,
	A::Output: Row,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync + HeapSize,
	A::Carry: Send + Sync + HeapSize,
	A::Output: Clone + Debug + StateCodec + Send + Sync + HeapSize,
	Contribution<A>: Send + Sync,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	fn build(
		operator_id: OperatorId,
		params: &ExtensionParams,
		aggregator: &A,
		window: CarryWindow<A>,
	) -> Result<Self, SdkError> {
		let CarryWindow {
			scope,
			idle_forget,
			seal_span,
			settings,
		} = window;
		aggregator.check_window(&settings)?;
		let immutable = match seal_span {
			Some(_) => None,
			None => settings.immutable,
		};
		if seal_span.is_none() && immutable.is_none() {
			return Err(ValueError::from(CoreError::OperatorWithWindowNeverCloses).into());
		}
		Ok(Self {
			scope,
			engine: TumblingCarryEngine::new(
				TumblingCarryConfig::builder(window_engine_config(params))
					.immutable(immutable)
					.idle_forget(idle_forget)
					.seals(seal_span.is_some())
					.build(),
			),
			runner: CarryRunner::new(scope.state(operator_id), seal_span, idle_forget),
			settings,
		})
	}

	fn route(&self, extracts: Extracts<A>) -> Routed<A> {
		let mut buckets: Routed<A> = Routing::default();
		for (op, (_, coord, group, contribution)) in extracts {
			let span = WindowSpan::for_coord(coord, self.settings.fixed_size());
			buckets.push(group, span, op, contribution);
		}
		buckets
	}

	#[instrument(name = "flow::operator::tumbling::accumulate", level = "trace", skip_all, fields(operator = A::NAME))]
	fn accumulate(
		&mut self,
		aggregator: &A,
		ctx: &mut impl GuestContext,
		buckets: Buckets<A>,
		order: Vec<(A::GroupKey, WindowSpan<A::Coord>)>,
	) -> Result<WindowResults<A>, SdkError> {
		let Self {
			scope,
			engine,
			runner,
			settings,
		} = self;
		Ok(scope.store(ctx, |store| {
			runner.apply(
				engine,
				store,
				buckets,
				order,
				|group, window_start| CarryDriver::<A>::row_key(group, window_start),
				|| aggregator.new_accumulator(settings),
				|group, span, value, prev_carry| {
					aggregator.build_output(group, span, value, prev_carry)
				},
				|value, prev_carry| aggregator.carry_forward(value, prev_carry),
			)
		})?)
	}

	fn apply(
		&mut self,
		aggregator: &A,
		ctx: &mut impl GuestContext,
		extracts: Extracts<A>,
	) -> Result<Option<(Rows<A>, Updates<A>, Rows<A>)>, SdkError> {
		let routing = self.route(extracts);
		if routing.is_empty() {
			return Ok(None);
		}
		let (buckets, order) = routing.finish();
		let results = self.accumulate(aggregator, ctx, buckets, order)?;
		let mut inserts: Rows<A> = Vec::new();
		let mut updates: Updates<A> = Vec::new();
		let mut removes: Rows<A> = Vec::new();
		for r in results {
			let time = r.first_time.expect("a carry result carries its first time");
			match r.kind {
				EmitKind::Insert => inserts.push((r.row_number, time, r.value)),
				EmitKind::Update => updates.push((r.row_number, time, r.prior, r.value)),
				EmitKind::Remove => removes.push((r.row_number, time, r.value)),
			}
		}
		Ok(Some((inserts, updates, removes)))
	}
}

impl<A> OperatorMetadata for CarryDriver<A>
where
	A: CarryEmit + 'static,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	const NAME: &'static str = A::NAME;
	const VERSION: &'static str = A::VERSION;
	const DESCRIPTION: &'static str = A::DESCRIPTION;
	const INPUT_COLUMNS: &'static [OperatorColumn] = A::INPUT_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = A::OUTPUT_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = A::CAPABILITIES;
}

impl<A> MountedOperator for CarryDriver<A>
where
	A: CarryEmit + Send + Sync + 'static,
	A::Output: Row,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync + HeapSize,
	A::Carry: Send + Sync + HeapSize,
	A::Output: Clone + Debug + StateCodec + Send + Sync + HeapSize,
	Contribution<A>: Send + Sync,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	type Class = Windowed;

	const WINDOW: WindowRequirements = WindowRequirements {
		takes_window: true,
		kinds: &["tumbling"],
		domain: <A::Coord as SealDomain>::SIZE_DOMAIN,
		needs: WindowNeeds::CLOSE,
	};

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default()
			.with_drops(total_drops(self.members.iter().map(|member| member.runner.drops()))))
	}

	fn create(operator_id: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<Self, SdkError> {
		let windows = member_windows(A::NAME, with)?
			.into_iter()
			.map(|(scope, with)| CarryWindow::read(scope, &with))
			.collect::<Result<Vec<_>, SdkError>>()?;
		let aggregator = A::create(operator_id, params)?;
		let members = windows
			.into_iter()
			.map(|window| CarryMember::build(operator_id, params, &aggregator, window))
			.collect::<Result<Vec<_>, SdkError>>()?;
		Ok(Self {
			aggregator,
			members,
		})
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext, timer: Timer<'_>) -> Result<(), SdkError> {
		let (member, timer) = fired_member(A::NAME, &mut self.members, |member| member.scope, &timer)?;
		let CarryMember {
			scope,
			engine,
			runner,
			..
		} = member;
		Ok(scope.store(ctx, |store| runner.on_timer(engine, store, fired_at(&timer), Self::row_key))?)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext, change: impl ChangeView) -> Result<(), SdkError> {
		let Self {
			aggregator,
			members,
		} = self;
		let mut extracts = Self::extract(aggregator, ctx, &change)?;
		let last = members.len().saturating_sub(1);
		for (position, member) in members.iter_mut().enumerate() {
			let extracts = match position == last {
				true => take(&mut extracts),
				false => extracts.clone(),
			};
			let Some((inserts, updates, removes)) = member.apply(aggregator, ctx, extracts)? else {
				continue;
			};
			Self::emit_batches(ctx, member.scope.target(), &inserts, &updates, &removes)?;
		}
		Ok(())
	}
}
