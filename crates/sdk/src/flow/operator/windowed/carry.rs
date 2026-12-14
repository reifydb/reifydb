// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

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
	operator::state::seal::domain::SealDomain,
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
		view::{ChangeView, ColumnsView, DiffView},
		windowed::{
			Routing, all_rows, fired_at,
			guest_as_host::GuestAsHost,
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

pub struct CarryDriver<A>
where
	A: CarryEmit,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	aggregator: A,
	engine: CarryEngine<A>,
	runner: CarryRunner<A::Coord>,
	settings: WindowSettings<A::Coord>,
}

impl<A> CarryDriver<A>
where
	A: CarryEmit,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	fn window_span(&self, coord: A::Coord) -> WindowSpan<A::Coord> {
		WindowSpan::for_coord(coord, self.settings.fixed_size())
	}

	fn row_key(group: &A::GroupKey, window_start: A::Coord) -> EncodedKey {
		window_row_key(group.into_encoded_key(), window_start)
	}

	#[instrument(name = "flow::operator::tumbling::route", level = "trace", skip_all, fields(operator = A::NAME))]
	fn route(&self, ctx: &mut impl GuestContext, change: &impl ChangeView) -> Result<Routed<A>, SdkError> {
		let mut buckets: Routed<A> = Routing::default();

		for di in 0..change.diff_count() {
			let Some(diff) = change.diff(di) else {
				continue;
			};
			match diff.kind() {
				DiffType::Insert => {
					if let Some(cols) = diff.post() {
						self.push_all(ctx, &cols, &mut buckets, true)?;
					}
				}
				DiffType::Update => {
					if let (Some(pre), Some(post)) = (diff.pre(), diff.post()) {
						let before =
							extract_rows(&self.aggregator, ctx, &pre, &all_rows(&pre))?;
						let after =
							extract_rows(&self.aggregator, ctx, &post, &all_rows(&post))?;
						self.push_extracted(before, &mut buckets, false);
						self.push_extracted(after, &mut buckets, true);
					}
				}
				DiffType::Remove => {
					if let Some(cols) = diff.pre() {
						self.push_all(ctx, &cols, &mut buckets, false)?;
					}
				}
			}
		}
		Ok(buckets)
	}

	fn push_all<C: ColumnsView>(
		&self,
		ctx: &mut impl GuestContext,
		cols: &C,
		buckets: &mut Routed<A>,
		is_add: bool,
	) -> Result<(), SdkError> {
		let extracted = extract_rows(&self.aggregator, ctx, cols, &all_rows(cols))?;
		self.push_extracted(extracted, buckets, is_add);
		Ok(())
	}

	fn push_extracted(&self, extracted: Vec<Extracted<A>>, buckets: &mut Routed<A>, is_add: bool) {
		for (_, coord, group, contribution) in extracted {
			let span = self.window_span(coord);
			let op = if is_add {
				AccumulatorOp::Add
			} else {
				AccumulatorOp::Remove
			};
			buckets.push(group, span, op, contribution);
		}
	}

	#[inline]
	#[instrument(name = "flow::operator::tumbling::emit", level = "trace", skip_all, fields(operator = A::NAME))]
	fn emit_batches(
		&self,
		ctx: &mut impl GuestContext,
		inserts: &[(RowNumber, DateTime, A::Output)],
		updates: &[(RowNumber, DateTime, Option<A::Output>, A::Output)],
		removes: &[(RowNumber, DateTime, A::Output)],
	) -> Result<(), SdkError> {
		let row_numbers: Vec<RowNumber> = inserts.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = inserts.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_insert(Target::All, inserts.iter().map(|(.., data)| data), &row_numbers, &times)?;
		let row_numbers: Vec<RowNumber> = updates.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = updates.iter().map(|(_, time, ..)| *time).collect();
		ctx.emit_update(
			Target::All,
			updates.iter().map(|(.., pre, post)| pre.as_ref().unwrap_or(post)),
			updates.iter().map(|(.., post)| post),
			&row_numbers,
			&times,
			&times,
		)?;
		let row_numbers: Vec<RowNumber> = removes.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = removes.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_remove(Target::All, removes.iter().map(|(.., data)| data), &row_numbers, &times)?;
		Ok(())
	}
}

impl<A> CarryDriver<A>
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
	#[instrument(name = "flow::operator::tumbling::accumulate", level = "trace", skip_all, fields(operator = A::NAME))]
	fn accumulate(
		&mut self,
		ctx: &mut impl GuestContext,
		buckets: Buckets<A>,
		order: Vec<(A::GroupKey, WindowSpan<A::Coord>)>,
	) -> Result<WindowResults<A>, SdkError> {
		let Self {
			aggregator,
			engine,
			runner,
			settings,
		} = &mut *self;
		Ok(runner.apply(
			engine,
			&mut GuestAsHost(ctx),
			buckets,
			order,
			|group, window_start| Self::row_key(group, window_start),
			|| aggregator.new_accumulator(settings),
			|group, span, value, prev_carry| aggregator.build_output(group, span, value, prev_carry),
			|value, prev_carry| aggregator.carry_forward(value, prev_carry),
		)?)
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
		Some(OperatorSample::default().with_drops(self.runner.drops()))
	}

	fn create(operator_id: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<Self, SdkError> {
		let idle_forget = <A::Coord as SealDomain>::idle_forget_of(with)?;
		with.require_window("tumbling")?;
		let seal_span = <A::Coord as SealDomain>::seal_span_of(with)?;
		let settings = <A::Coord as SealDomain>::window_settings_of(with)?;
		let aggregator = A::create(operator_id, params)?;
		aggregator.check_window(&settings)?;
		let engine_config = window_engine_config(params);
		let immutable = match seal_span {
			Some(_) => None,
			None => settings.immutable,
		};
		if seal_span.is_none() && immutable.is_none() {
			return Err(ValueError::from(CoreError::OperatorWithWindowNeverCloses).into());
		}
		Ok(Self {
			aggregator,
			engine: TumblingCarryEngine::new(
				TumblingCarryConfig::builder(engine_config)
					.immutable(immutable)
					.idle_forget(idle_forget)
					.seals(seal_span.is_some())
					.build(),
			),
			runner: CarryRunner::new(operator_id, seal_span, idle_forget),
			settings,
		})
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext, timer: Timer<'_>) -> Result<(), SdkError> {
		Ok(self.runner.on_timer(&mut self.engine, &mut GuestAsHost(ctx), fired_at(&timer), Self::row_key)?)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext, change: impl ChangeView) -> Result<(), SdkError> {
		let routing = self.route(ctx, &change)?;
		if routing.is_empty() {
			return Ok(());
		}
		let (buckets, order) = routing.finish();

		let results = self.accumulate(ctx, buckets, order)?;

		let mut inserts: Vec<(RowNumber, DateTime, A::Output)> = Vec::new();
		let mut updates: Vec<(RowNumber, DateTime, Option<A::Output>, A::Output)> = Vec::new();
		let mut removes: Vec<(RowNumber, DateTime, A::Output)> = Vec::new();
		for r in results {
			let time = r.first_time.expect("a carry result carries its first time");
			match r.kind {
				EmitKind::Insert => inserts.push((r.row_number, time, r.value)),
				EmitKind::Update => updates.push((r.row_number, time, r.prior, r.value)),
				EmitKind::Remove => removes.push((r.row_number, time, r.value)),
			}
		}
		self.emit_batches(ctx, &inserts, &updates, &removes)?;

		Ok(())
	}
}
