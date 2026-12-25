// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_flow_window::{
	driver::{runner::WindowRunner, tumbling::finish_staged},
	engine::tumbling::{
		RoutedWindows, TumblingEngine,
		stage::carry::{Carry as CarryStage, CarryFold},
	},
	settings::WindowSettings,
	state::seal::{coord::Coord, domain::SealDomain},
};
use reifydb_model::{
	common::{WindowNeeds, WindowRequirements},
	error::CoreError,
	interface::catalog::flow::OperatorId,
	metrics::heap::{DropCounts, HeapSize},
	operator_with::ApplyWith,
};
use reifydb_value::{config::ExtensionParams, error::ValueError};

use crate::{
	error::SdkError,
	flow::operator::{
		column::row::Row,
		context::GuestContext,
		timer::Timer,
		view::ChangeView,
		windowed::{
			fired_at,
			hooks::group_identity,
			member::Scope,
			operator::{CarryEmit, Contribution, Contributions, WindowedOperator},
			publish::Emitted,
			row::{
				Carry, SealSpan,
				member::window_emits,
				stage::{DriverStage, Home, StageMember},
			},
			rows::ExtractedDiffs,
			window_engine_config,
		},
	},
};

type Span<A> = <<A as WindowedOperator>::Coord as Coord>::Span;
type Engine<A> = CarryStage<<A as CarryEmit>::Carry, <A as WindowedOperator>::Output>;

pub struct CarryWindow<A: CarryEmit> {
	scope: Scope,
	seal_span: Option<SealSpan<A>>,
	settings: WindowSettings<A::Coord>,
}

pub struct CarryMember<A>
where
	A: CarryEmit,
	A::Output: Clone + Debug + StateCodec + HeapSize,
{
	scope: Scope,
	state: OperatorId,
	engine: TumblingEngine<A::GroupKey, A::Coord, A::Accumulator, Engine<A>>,
	runner: WindowRunner<A::Coord>,
	seal_span: Option<SealSpan<A>>,
	immutable: Option<Span<A>>,
	settings: WindowSettings<A::Coord>,
	routed: Option<RoutedWindows<A::GroupKey, A::Coord, Contributions<A>>>,
}

impl<A> StageMember<A> for Carry
where
	A: CarryEmit,
	A::Output: Clone + Debug + StateCodec + HeapSize,
{
	type Engine = Engine<A>;
	type Member = CarryMember<A>;
}

impl<A> DriverStage<A> for Carry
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
	type Window = CarryWindow<A>;

	const WINDOW: WindowRequirements = WindowRequirements {
		takes_window: true,
		kinds: &["tumbling"],
		domain: <A::Coord as SealDomain>::SIZE_DOMAIN,
		needs: WindowNeeds::CLOSE,
	};
	const HOUSED_ALONE: bool = true;

	fn read(scope: Scope, with: &ApplyWith) -> Result<CarryWindow<A>, SdkError> {
		with.reject_forget()?;
		with.require_window("tumbling")?;
		Ok(CarryWindow {
			scope,
			seal_span: <A::Coord as SealDomain>::seal_span_of(with)?,
			settings: <A::Coord as SealDomain>::window_settings_of(with)?,
		})
	}

	fn build(
		operator_id: OperatorId,
		params: &ExtensionParams,
		aggregator: &A,
		window: CarryWindow<A>,
	) -> Result<CarryMember<A>, SdkError> {
		let CarryWindow {
			scope,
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
		let state = scope.state(operator_id);
		let config = window_engine_config(params);
		Ok(CarryMember {
			scope,
			state,
			runner: WindowRunner::new(state, settings.fixed_size(), None, seal_span, &config),
			engine: TumblingEngine::staged(config),
			seal_span,
			immutable,
			settings,
			routed: None,
		})
	}

	fn scope(member: &CarryMember<A>) -> Scope {
		member.scope
	}

	fn state(member: &CarryMember<A>) -> OperatorId {
		member.state
	}

	fn seals(member: &CarryMember<A>) -> bool {
		member.seal_span.is_some()
	}

	fn size(member: &CarryMember<A>) -> Span<A> {
		member.settings.fixed_size()
	}

	fn drops(member: &CarryMember<A>) -> DropCounts {
		member.runner.drops()
	}

	fn sealed_below(member: &CarryMember<A>, ctx: &mut impl GuestContext) -> Result<Option<u64>, SdkError> {
		let Some(seal_span) = member.seal_span else {
			return Ok(None);
		};
		let watermark = member.scope.store(ctx, |store| <A::Coord as SealDomain>::operator_watermark(store))?;
		Ok(Some(<A::Coord as SealDomain>::first_admitted(watermark, seal_span).to_order()))
	}

	fn admit(
		members: &mut [CarryMember<A>],
		ctx: &mut impl GuestContext,
		diffs: &ExtractedDiffs<A>,
		home: &mut Home<A, Self>,
	) -> Result<(), SdkError> {
		for member in members {
			let routed = member.runner.route_extracted(diffs)?;
			if routed.windows.is_empty() && ctx.batch_place().is_whole() {
				member.routed = None;
				continue;
			}
			let runner = &mut member.runner;
			if let Some(first_admitted) = member.scope.store(ctx, |store| runner.admit(store))? {
				home.seal_member_below(member.state, first_admitted.to_order());
			}
			member.routed = Some(routed);
		}
		Ok(())
	}

	fn close_change(
		member: &mut CarryMember<A>,
		ctx: &mut impl GuestContext,
		newest: A::Coord,
		home: &mut Home<A, Self>,
	) -> Result<(), SdkError> {
		let CarryMember {
			scope,
			state,
			engine,
			runner,
			..
		} = member;
		scope.store(ctx, |store| {
			home.lend(*state, engine, |engine| runner.close_change(engine, store, newest))
		})?;
		Ok(())
	}

	fn on_timer(
		member: &mut CarryMember<A>,
		_aggregator: &A,
		ctx: &mut impl GuestContext,
		timer: Timer<'_>,
		home: &mut Home<A, Self>,
	) -> Result<Option<Emitted<A>>, SdkError> {
		if member.seal_span.is_none() || !<A::Coord as SealDomain>::arms_timer() {
			return Ok(None);
		}
		let CarryMember {
			scope,
			state,
			engine,
			runner,
			..
		} = member;
		let fired = fired_at(&timer);
		scope.store(ctx, |store| {
			home.lend(*state, engine, |engine| runner.on_timer(engine, store, timer.kind, fired))
		})?;
		Ok(None)
	}

	fn apply<C: GuestContext, V: ChangeView>(
		member: &mut CarryMember<A>,
		aggregator: &A,
		ctx: &mut C,
		_change: &V,
		_extracted: &mut Option<ExtractedDiffs<A>>,
		home: &mut Home<A, Self>,
	) -> Result<Option<Emitted<A>>, SdkError> {
		let CarryMember {
			scope,
			state,
			engine,
			runner,
			immutable,
			settings,
			routed,
			..
		} = member;
		let Some(routed) = routed.take() else {
			return Ok(None);
		};
		let fold = CarryFold::new(
			|| aggregator.new_accumulator(settings),
			|group: &A::GroupKey, span, value: &_, prev: Option<&A::Carry>| {
				aggregator.build_output(group, span, value, prev)
			},
			|value: &_, prev: Option<&A::Carry>| aggregator.carry_forward(value, prev),
		)
		.immutable(*immutable);
		let emits = scope.store(ctx, |store| {
			home.lend(*state, engine, |engine| {
				runner.apply_staged(engine, store, routed, |engine, store, routed| {
					finish_staged(
						engine,
						store,
						routed,
						group_identity,
						&fold,
						|_, _, row: &A::Output| Some(row.clone()),
					)
				})
			})
		})?;
		Ok(Some(window_emits::<A>(emits)))
	}
}
