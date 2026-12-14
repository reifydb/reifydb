// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowNeeds, WindowRequirements, WindowSizeDomain},
	error::CoreError,
	interface::catalog::flow::OperatorId,
	key::operator::state::group::GroupId,
	metrics::heap::{HeapSize, OperatorSample},
	operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_flow_async::{
	operator::state::seal::domain::SealDomain,
	window::{
		driver::{
			rolling::{RollingRunner, route_rolling},
			runner::WindowRunner,
		},
		engine::{pane::PaneSpans, tumbling::TumblingEngine},
		kind::sliding::fits_slide,
	},
};
use reifydb_value::{config::ExtensionParams, error::ValueError, util::hash::xxh3_128};

use crate::{
	error::SdkError,
	flow::operator::{
		MountedOperator,
		column::row::Row,
		context::{GuestContext, Windowed},
		timer::Timer,
		view::ChangeView,
		windowed::{
			fired_at,
			guest_as_host::GuestAsHost,
			operator::{Contribution, Emit, KindSet},
			plain::{PlainDriver, RollingInput, RollingMode},
			rolling_engine,
			rows::SdkRows,
			window_engine_config,
		},
	},
};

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
		needs: if <A::Kinds as KindSet<A>>::ROLLING {
			WindowNeeds::PANE
		} else {
			WindowNeeds::NONE
		},
	};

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
			&& with.windows.single().is_some_and(|(kind, _)| kind.name() == "rolling");
		let slides = with.windows.single().is_some_and(|(kind, _)| kind.name() == "sliding");
		let sessions = with.windows.single().is_some_and(|(kind, _)| kind.name() == "session");
		if !rolls && !slides && !sessions {
			with.require_window("tumbling")?;
		}
		let seal_span = <A::Coord as SealDomain>::seal_span_of(with)?;
		let settings = <A::Coord as SealDomain>::window_settings_of(with)?;
		with.check_session_window()?;
		let aggregator = A::create(operator_id, params)?;
		aggregator.check_window(&settings)?;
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
