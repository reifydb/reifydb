// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_flow_window::{
	driver::{
		hooks::WindowEmits,
		rolling::{RollingRunner, route_rolling},
		runner::WindowRunner,
		session::route_session,
	},
	engine::{
		pane::PaneSpans,
		tumbling::{RoutedWindows, TumblingEngine, home::SlotHome},
	},
	kind::sliding::fits_slide,
	settings::WindowSettings,
	state::seal::{coord::Coord, domain::SealDomain},
};
use reifydb_model::{
	common::{OnEmpty, WindowKind},
	error::CoreError,
	interface::catalog::flow::OperatorId,
	key::operator::state::group::GroupId,
	metrics::heap::{DropCounts, HeapSize},
	operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_value::{config::ExtensionParams, error::ValueError, util::hash::xxh3_128};

use crate::{
	error::SdkError,
	flow::operator::{
		column::row::Row,
		context::GuestContext,
		timer::Timer,
		view::ChangeView,
		windowed::{
			fired_at,
			hooks::SdkHooks,
			member::Scope,
			operator::{Contribution, Contributions, Emit, KindSet, WindowedOperator},
			publish::Emitted,
			rolling_engine,
			row::{PlainMember, RollingInput, RollingMode, RowDriver, SealSpan},
			rows::{ExtractedDiffs, SdkRows},
			window_engine_config,
		},
	},
};

pub struct PlainWindow<A: Emit> {
	scope: Scope,
	seal_span: Option<SealSpan<A>>,
	settings: WindowSettings<A::Coord>,
}

fn is_kind<A: Emit>(settings: &WindowSettings<A::Coord>, kind: &str) -> bool {
	settings.kind.name() == kind
}

pub(crate) fn window_emits<A: WindowedOperator>(emits: WindowEmits<A::Output>) -> Emitted<A> {
	let updates = emits
		.updates
		.into_iter()
		.map(|(number, pre_time, post_time, pre, post)| (number, pre_time, post_time, Some(pre), post))
		.collect();
	(emits.inserts, updates, emits.removes)
}

impl<A: Emit> PlainWindow<A> {
	pub(crate) fn read(scope: Scope, with: &ApplyWith) -> Result<Self, SdkError> {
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
		Ok(Self {
			scope,
			seal_span,
			settings,
		})
	}
}

impl<A> PlainMember<A>
where
	A: Emit + Send + Sync + 'static,
	A::Output: Row,
	A::Output: Clone + StateCodec + HeapSize,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync,
	Contribution<A>: Send + Sync + StateCodec + HeapSize,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	pub(crate) fn build(
		operator_id: OperatorId,
		params: &ExtensionParams,
		aggregator: &A,
		window: PlainWindow<A>,
	) -> Result<Self, SdkError> {
		let PlainWindow {
			scope,
			seal_span,
			settings,
		} = window;
		aggregator.check_window(&settings)?;
		let counted = scope.state(operator_id);
		let rolls = <A::Kinds as KindSet<A>>::ROLLING && is_kind::<A>(&settings, "rolling");
		let sessions = is_kind::<A>(&settings, "session");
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
				runner: RollingRunner::new(counted, spans.size, spans.lag, Some(pane)),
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
		let slide = if is_kind::<A>(&settings, "sliding") {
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
				Some(WindowRunner::sessions(counted, gap, seal_span, &window_engine_config(params)))
			}
			(false, false) => Some(WindowRunner::new(
				counted,
				settings.fixed_size(),
				slide,
				seal_span,
				&window_engine_config(params),
			)),
		};
		Ok(Self {
			scope,
			state: counted,
			engine: TumblingEngine::new(window_engine_config(params)),
			rolling,
			runner,
			sessions,
			seal_span,
			settings,
		})
	}

	pub(crate) fn drops(&self) -> DropCounts {
		match (&self.rolling, &self.runner) {
			(Some(mode), _) => mode.runner.drops(),
			(None, Some(runner)) => runner.drops(),
			(None, None) => {
				panic!("{}: a windowed driver has neither a rolling mode nor a runner", A::NAME)
			}
		}
	}

	pub(crate) fn sealed_below(&self, ctx: &mut impl GuestContext) -> Result<Option<u64>, SdkError> {
		let Some(seal_span) = self.seal_span else {
			return Ok(None);
		};
		let watermark = self.scope.store(ctx, |store| <A::Coord as SealDomain>::operator_watermark(store))?;
		Ok(Some(<A::Coord as SealDomain>::first_admitted(watermark, seal_span).to_order()))
	}

	pub(crate) fn close_change(
		&mut self,
		ctx: &mut impl GuestContext,
		newest: A::Coord,
		home: &mut SlotHome<A::Accumulator>,
	) -> Result<(), SdkError> {
		let Self {
			scope,
			state,
			engine,
			runner: Some(runner),
			..
		} = self
		else {
			unreachable!("create refuses a rolling window over slots")
		};
		scope.store(ctx, |store| {
			home.lend(*state, engine, |engine| runner.close_change(engine, store, newest))
		})?;
		Ok(())
	}

	pub(crate) fn on_timer(
		&mut self,
		aggregator: &A,
		ctx: &mut impl GuestContext,
		timer: Timer<'_>,
		home: &mut SlotHome<A::Accumulator>,
	) -> Result<Option<Emitted<A>>, SdkError> {
		if self.seal_span.is_none() || !<A::Coord as SealDomain>::arms_timer() {
			return Ok(None);
		}
		let Self {
			scope,
			state,
			engine,
			rolling,
			runner,
			sessions,
			settings,
			..
		} = self;
		let fired = fired_at(&timer);
		scope.store(ctx, |store| match (timer.kind, rolling, *sessions, runner) {
			(TimerKind::Seal, Some(mode), _, _) => RowDriver::run_rolling(
				aggregator,
				mode,
				settings,
				store,
				RollingInput::Timer(timer.kind, fired),
			)
			.map(Some),
			(TimerKind::Seal, None, true, Some(runner)) => {
				home.lend(*state, engine, |engine| {
					runner.on_session_timers(engine, store, from_ref(&timer.key), fired)
				})?;
				Ok(Some((Vec::new(), Vec::new(), Vec::new())))
			}
			(kind, None, _, Some(runner)) => {
				home.lend(*state, engine, |engine| runner.on_timer(engine, store, kind, fired))?;
				Ok(Some((Vec::new(), Vec::new(), Vec::new())))
			}
			(kind, ..) => Err(SdkError::OperatorError(format!(
				"{}: a {:?} timer fired that this window never arms",
				A::NAME,
				kind
			))),
		})
	}

	pub(crate) fn apply<C: GuestContext, V: ChangeView>(
		&mut self,
		aggregator: &A,
		ctx: &mut C,
		change: &V,
		extracted: &mut Option<ExtractedDiffs<A>>,
		home: &mut SlotHome<A::Accumulator>,
	) -> Result<Option<Emitted<A>>, SdkError> {
		if self.sessions {
			return self.apply_session(aggregator, ctx, change, home).map(Some);
		}
		if self.rolling.is_some() {
			return self.apply_rolling(aggregator, ctx, change);
		}
		let diffs = match extracted {
			Some(diffs) => diffs,
			None => extracted.insert(SdkRows::new(aggregator, ctx, change).extract()?),
		};
		self.apply_tumbling(aggregator, ctx, diffs, home).map(Some)
	}

	fn apply_tumbling(
		&mut self,
		aggregator: &A,
		ctx: &mut impl GuestContext,
		diffs: &ExtractedDiffs<A>,
		home: &mut SlotHome<A::Accumulator>,
	) -> Result<Emitted<A>, SdkError> {
		let Self {
			scope,
			state,
			engine,
			runner: Some(runner),
			settings,
			..
		} = self
		else {
			unreachable!("create builds a runner for every tumbling or sliding window")
		};
		let routed: RoutedWindows<A::GroupKey, A::Coord, Contributions<A>> = runner.route_extracted(diffs)?;
		if routed.windows.is_empty() {
			return Ok((Vec::new(), Vec::new(), Vec::new()));
		}
		let emits = scope.store(ctx, |store| {
			home.lend(*state, engine, |engine| {
				runner.apply(engine, store, routed, &mut SdkHooks::new(aggregator, settings))
			})
		})?;
		Ok(window_emits::<A>(emits))
	}

	fn apply_session<C: GuestContext, V: ChangeView>(
		&mut self,
		aggregator: &A,
		ctx: &mut C,
		change: &V,
		home: &mut SlotHome<A::Accumulator>,
	) -> Result<Emitted<A>, SdkError> {
		let Self {
			scope,
			state,
			engine,
			runner: Some(runner),
			settings,
			..
		} = self
		else {
			unreachable!("create builds a runner for every session window")
		};
		let routed = route_session(&mut SdkRows::sessions(aggregator, ctx, change))?;
		if routed.ops.is_empty() && routed.refused == 0 && ctx.batch_place().is_whole() {
			return Ok((Vec::new(), Vec::new(), Vec::new()));
		}
		let emits = scope.store(ctx, |store| {
			home.lend(*state, engine, |engine| {
				runner.apply_session(engine, store, routed, &mut SdkHooks::new(aggregator, settings))
			})
		})?;
		Ok(window_emits::<A>(emits))
	}

	fn apply_rolling<C: GuestContext, V: ChangeView>(
		&mut self,
		aggregator: &A,
		ctx: &mut C,
		change: &V,
	) -> Result<Option<Emitted<A>>, SdkError> {
		let Self {
			scope,
			rolling: Some(mode),
			settings,
			..
		} = self
		else {
			unreachable!("apply takes this path for a rolling mode only")
		};
		let routed = route_rolling(&mut SdkRows::new(aggregator, ctx, change), Some(mode.pane), &|group| {
			GroupId::window(xxh3_128(group.into_encoded_key().as_slice()), 0)
		})?;
		if routed.is_empty() && ctx.batch_place().is_whole() {
			return Ok(None);
		}
		scope.store(ctx, |store| {
			RowDriver::run_rolling(aggregator, mode, settings, store, RollingInput::Batch(routed))
		})
		.map(Some)
	}
}
