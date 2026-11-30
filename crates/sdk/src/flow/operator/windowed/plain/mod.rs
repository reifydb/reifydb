// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowRequirements, WindowSizeDomain},
	error::CoreError,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::state::GroupId,
	metrics::heap::{HeapSize, OperatorSample},
	operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_flow_async::{
	operator::state::seal::{coord::Coord, domain::SealDomain, ledger::FiredAt},
	window::{
		driver::{
			rolling::{RollingRunner, RoutedPanes, RowHooks, route_rolling},
			route::Routed,
			runner::WindowRunner,
			session::route_session,
			store::WindowStore,
		},
		engine::{
			pane::{PaneEngine, PaneSpans, RollingEmit},
			tumbling::TumblingEngine,
		},
		kind::sliding::fits_slide,
		meta::NoKey,
		settings::WindowSettings,
	},
};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	util::hash::xxh3_128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::{operator::OperatorColumn, row::Row},
		context::{GuestContext, Windowed},
		timer::Timer,
		view::ChangeView,
		windowed::{
			fired_at,
			guest_as_host::GuestAsHost,
			hooks::SdkHooks,
			operator::{Contribution, Contributions, Emit, KindSet, WindowedOperator},
			publish::{Emitted, UpdateRow},
			rolling_engine, rolling_output,
			rows::SdkRows,
			window_engine_config,
		},
	},
};

type SealSpan<A> = <<A as WindowedOperator>::Coord as SealDomain>::SealSpan;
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

pub struct PlainDriver<A>
where
	A: Emit,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	aggregator: A,
	engine: TumblingEngine<A::GroupKey, A::Coord, A::Accumulator>,
	rolling: Option<RollingMode<A>>,
	runner: Option<WindowRunner<A::Coord>>,
	sessions: bool,
	seal_span: Option<SealSpan<A>>,
	settings: WindowSettings<A::Coord>,
}

impl<A> PlainDriver<A>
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

	#[allow(clippy::too_many_arguments)]
	fn apply_plain_tumbling<C: GuestContext, V: ChangeView>(
		aggregator: &A,
		engine: &mut TumblingEngine<A::GroupKey, A::Coord, A::Accumulator>,
		runner: &mut WindowRunner<A::Coord>,
		settings: &WindowSettings<A::Coord>,
		ctx: &mut C,
		change: &V,
	) -> Result<Emitted<A>, SdkError> {
		let mut emitted: Emitted<A> = (Vec::new(), Vec::new(), Vec::new());
		let mut rows = SdkRows::new(aggregator, ctx, change);
		let routed: Routed<A::GroupKey, A::Coord, Contributions<A>> = runner.route(&mut rows)?;
		drop(rows);
		if routed.buckets.is_empty() {
			return Ok(emitted);
		}
		let emits =
			runner.apply(engine, &mut GuestAsHost(ctx), routed, &mut SdkHooks::new(aggregator, settings))?;
		emitted.0 = emits.inserts;
		emitted.1 = emits
			.updates
			.into_iter()
			.map(|(number, pre_time, post_time, pre, post)| (number, pre_time, post_time, Some(pre), post))
			.collect();
		emitted.2 = emits.removes;
		Ok(emitted)
	}

	fn apply_plain_session<C: GuestContext, V: ChangeView>(
		aggregator: &A,
		engine: &mut TumblingEngine<A::GroupKey, A::Coord, A::Accumulator>,
		runner: &mut WindowRunner<A::Coord>,
		settings: &WindowSettings<A::Coord>,
		ctx: &mut C,
		change: &V,
	) -> Result<Emitted<A>, SdkError> {
		let mut emitted: Emitted<A> = (Vec::new(), Vec::new(), Vec::new());
		let mut rows = SdkRows::sessions(aggregator, ctx, change);
		let routed = route_session(&mut rows)?;
		drop(rows);
		if routed.ops.is_empty() && routed.refused == 0 {
			return Ok(emitted);
		}
		let emits = runner.apply_session(
			engine,
			&mut GuestAsHost(ctx),
			routed,
			&mut SdkHooks::new(aggregator, settings),
		)?;
		emitted.0 = emits.inserts;
		emitted.1 = emits
			.updates
			.into_iter()
			.map(|(number, pre_time, post_time, pre, post)| (number, pre_time, post_time, Some(pre), post))
			.collect();
		emitted.2 = emits.removes;
		Ok(emitted)
	}

	#[inline]
	fn emit_batches(
		&self,
		ctx: &mut impl GuestContext,
		inserts: &[(RowNumber, DateTime, A::Output)],
		updates: &[UpdateRow<A>],
		removes: &[(RowNumber, DateTime, A::Output)],
	) -> Result<(), SdkError> {
		let row_numbers: Vec<RowNumber> = inserts.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = inserts.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_insert(inserts.iter().map(|(.., data)| data), &row_numbers, &times)?;
		let row_numbers: Vec<RowNumber> = updates.iter().map(|(rn, ..)| *rn).collect();
		let pre_times: Vec<DateTime> = updates.iter().map(|(_, time, ..)| *time).collect();
		let post_times: Vec<DateTime> = updates.iter().map(|(_, _, time, ..)| *time).collect();
		ctx.emit_update(
			updates.iter().map(|(.., pre, post)| pre.as_ref().unwrap_or(post)),
			updates.iter().map(|(.., post)| post),
			&row_numbers,
			&pre_times,
			&post_times,
		)?;
		let row_numbers: Vec<RowNumber> = removes.iter().map(|(rn, ..)| *rn).collect();
		let times: Vec<DateTime> = removes.iter().map(|(_, time, _)| *time).collect();
		ctx.emit_remove(removes.iter().map(|(.., data)| data), &row_numbers, &times)?;
		Ok(())
	}
}

impl<A> OperatorMetadata for PlainDriver<A>
where
	A: Emit + 'static,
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

impl<A> MountedOperator for PlainDriver<A>
where
	A: Emit + Send + Sync + 'static,
	A::Output: Row,
	A::Output: Clone + StateCodec + HeapSize,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync + HeapSize,
	Contribution<A>: Send + Sync + StateCodec + HeapSize,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	type Class = Windowed;

	const WINDOW: WindowRequirements = WindowRequirements {
		takes_window: true,
		kinds: match (
			<A::Kinds as KindSet<A>>::ROLLING,
			matches!(<A::Coord as SealDomain>::SIZE_DOMAIN, WindowSizeDomain::Time),
		) {
			(true, true) => &["tumbling", "sliding", "session", "rolling"],
			(true, false) => &["tumbling", "sliding", "rolling"],
			(false, true) => &["tumbling", "sliding", "session"],
			(false, false) => &["tumbling", "sliding"],
		},
		domain: <A::Coord as SealDomain>::SIZE_DOMAIN,
		needs_pane: <A::Kinds as KindSet<A>>::ROLLING,
	};

	const UNMANAGED_BECAUSE: Option<&'static str> = None;

	fn sample(&self) -> Option<OperatorSample> {
		let drops = match (&self.rolling, &self.runner) {
			(Some(mode), _) => mode.runner.drops(),
			(None, Some(runner)) => runner.drops(),
			(None, None) => {
				panic!("{}: a windowed driver has neither a rolling mode nor a runner", A::NAME)
			}
		};
		Some(OperatorSample::default().with_drops(drops))
	}

	fn create(operator_id: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<Self, SdkError> {
		with.reject_forget()?;
		let rolls = <A::Kinds as KindSet<A>>::ROLLING
			&& with.window.as_ref().is_some_and(|kind| kind.name() == "rolling");
		let slides = with.window.as_ref().is_some_and(|kind| kind.name() == "sliding");
		let sessions = with.window.as_ref().is_some_and(|kind| kind.name() == "session");
		if !rolls && !slides && !sessions {
			with.require_window("tumbling")?;
		}
		let seal_span = <A::Coord as SealDomain>::seal_span_of(with)?;
		let settings = <A::Coord as SealDomain>::window_settings_of(with)?;
		with.check_session_window()?;
		let aggregator = A::create(operator_id, params, with)?;
		let rolling = if rolls {
			let Some(pane) = settings.pane else {
				return Err(ValueError::from(CoreError::OperatorWithPaneMissing).into());
			};
			if !<A::Kinds as KindSet<A>>::compacts(&aggregator.new_accumulator(&settings)) {
				return Err(ValueError::from(CoreError::OperatorRollingUnbounded {
					operator: A::NAME,
				})
				.into());
			}
			let spans = PaneSpans {
				size: settings.fixed_size(),
				lag: settings.lag.unwrap_or_default(),
				drop: settings.drop,
				retract: settings.immutable.unwrap_or(settings.drop),
			};
			let carries = matches!(
				settings.kind,
				WindowKind::Rolling {
					on_empty: OnEmpty::Carry,
					..
				}
			);
			if carries && !A::CARRIES_EMPTY {
				return Err(ValueError::from(CoreError::OperatorRollingCarryUnsupported {
					operator: A::NAME,
				})
				.into());
			}
			Some(RollingMode {
				engine: rolling_engine::<A>(spans),
				runner: RollingRunner::new(operator_id, spans.size, spans.lag, Some(pane)),
				pane,
				on_empty: if carries {
					OnEmpty::Carry
				} else {
					OnEmpty::Remove
				},
			})
		} else {
			None
		};
		let slide = if slides {
			let Some(slide) = settings.slide else {
				panic!("{}: a sliding window reached create without a slide", A::NAME);
			};
			if !fits_slide(settings.fixed_size(), slide) {
				return Err(SdkError::OperatorError(format!(
					"{}: a sliding window needs a slide above zero and below its size",
					A::NAME
				)));
			}
			Some(slide)
		} else {
			None
		};
		let runner = match (rolls, sessions) {
			(true, _) => None,
			(false, true) => {
				let Some(gap) = settings.gap else {
					panic!("{}: a session window reached create without a gap", A::NAME);
				};
				Some(WindowRunner::sessions(operator_id, gap, seal_span, &window_engine_config(params)))
			}
			(false, false) => Some(WindowRunner::new(
				operator_id,
				settings.fixed_size(),
				slide,
				seal_span,
				&window_engine_config(params),
			)),
		};
		Ok(Self {
			aggregator,
			engine: TumblingEngine::new(window_engine_config(params)),
			rolling,
			runner,
			sessions,
			seal_span,
			settings,
		})
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext, timer: Timer<'_>) -> Result<(), SdkError> {
		if self.seal_span.is_none() || !<A::Coord as SealDomain>::arms_timer() {
			return Ok(());
		}
		let Self {
			aggregator,
			engine,
			rolling,
			runner,
			sessions,
			settings,
			..
		} = &mut *self;
		let mut store = GuestAsHost(ctx);
		let fired = fired_at(&timer);
		let (inserts, updates, removes) = match (timer.kind, rolling, *sessions, runner) {
			(TimerKind::Seal, Some(mode), _, _) => Self::run_rolling(
				aggregator,
				mode,
				settings,
				&mut store,
				RollingInput::Timer(timer.kind, fired),
			)?,
			(TimerKind::Seal, None, true, Some(runner)) => {
				runner.on_session_timers(engine, &mut store, from_ref(&timer.key), fired)?;
				(Vec::new(), Vec::new(), Vec::new())
			}
			(kind, None, _, Some(runner)) => {
				runner.on_timer(engine, &mut store, kind, fired)?;
				(Vec::new(), Vec::new(), Vec::new())
			}
			(kind, ..) => {
				return Err(SdkError::OperatorError(format!(
					"{}: a {:?} timer fired that this window never arms",
					A::NAME,
					kind
				)));
			}
		};
		self.emit_batches(ctx, &inserts, &updates, &removes)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext, change: impl ChangeView) -> Result<(), SdkError> {
		if self.sessions {
			let (inserts, updates, removes) = {
				let Self {
					aggregator,
					engine,
					runner: Some(runner),
					settings,
					..
				} = &mut *self
				else {
					unreachable!("create builds a runner for every session window")
				};
				Self::apply_plain_session(aggregator, engine, runner, settings, ctx, &change)?
			};
			return self.emit_batches(ctx, &inserts, &updates, &removes);
		}
		if let Some(pane) = self.rolling.as_ref().map(|mode| mode.pane) {
			let routed = route_rolling(
				&mut SdkRows::new(&self.aggregator, ctx, &change),
				Some(pane),
				&|group| GroupId::window(xxh3_128(group.into_encoded_key().as_slice()), 0),
			)?;
			if routed.is_empty() {
				return Ok(());
			}
			let Self {
				aggregator,
				rolling: Some(mode),
				settings,
				..
			} = &mut *self
			else {
				unreachable!("the rolling mode was present a line above")
			};
			let (inserts, updates, removes) = Self::run_rolling(
				aggregator,
				mode,
				settings,
				&mut GuestAsHost(ctx),
				RollingInput::Batch(routed),
			)?;
			return self.emit_batches(ctx, &inserts, &updates, &removes);
		}
		let (inserts, updates, removes) = {
			let Self {
				aggregator,
				engine,
				runner: Some(runner),
				settings,
				..
			} = &mut *self
			else {
				unreachable!("create builds a runner for every tumbling or sliding window")
			};
			Self::apply_plain_tumbling(aggregator, engine, runner, settings, ctx, &change)?
		};
		self.emit_batches(ctx, &inserts, &updates, &removes)?;

		Ok(())
	}
}

#[cfg(test)]
mod tests;
