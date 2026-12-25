// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_flow_window::{
	engine::tumbling::stage::NoCarry,
	state::seal::{coord::Coord, domain::SealDomain},
};
use reifydb_model::{
	common::{WindowNeeds, WindowRequirements, WindowSizeDomain},
	interface::catalog::flow::OperatorId,
	metrics::heap::{DropCounts, HeapSize},
	operator_with::ApplyWith,
};
use reifydb_value::config::ExtensionParams;

use crate::{
	error::SdkError,
	flow::operator::{
		column::row::Row,
		context::GuestContext,
		timer::Timer,
		view::ChangeView,
		windowed::{
			member::Scope,
			operator::{Contribution, Emit, KindSet},
			publish::Emitted,
			row::{
				PlainMember,
				member::PlainWindow,
				stage::{DriverStage, Home, StageMember},
			},
			rows::ExtractedDiffs,
		},
	},
};

impl<A: Emit> StageMember<A> for NoCarry {
	type Engine = NoCarry;
	type Member = PlainMember<A>;
}

impl<A> DriverStage<A> for NoCarry
where
	A: Emit + Send + Sync + 'static,
	A::Output: Row,
	A::Output: Clone + StateCodec + HeapSize,
	A::GroupKey: Send + Sync,
	A::Accumulator: Send + Sync + HeapSize,
	Contribution<A>: Send + Sync + StateCodec + HeapSize,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
{
	type Window = PlainWindow<A>;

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
	const HOUSED_ALONE: bool = false;

	fn read(scope: Scope, with: &ApplyWith) -> Result<PlainWindow<A>, SdkError> {
		PlainWindow::read(scope, with)
	}

	fn build(
		operator_id: OperatorId,
		params: &ExtensionParams,
		aggregator: &A,
		window: PlainWindow<A>,
	) -> Result<PlainMember<A>, SdkError> {
		PlainMember::build(operator_id, params, aggregator, window)
	}

	fn scope(member: &PlainMember<A>) -> Scope {
		member.scope
	}

	fn state(member: &PlainMember<A>) -> OperatorId {
		member.state
	}

	fn seals(member: &PlainMember<A>) -> bool {
		member.seal_span.is_some()
	}

	fn size(member: &PlainMember<A>) -> <A::Coord as Coord>::Span {
		member.settings.fixed_size()
	}

	fn drops(member: &PlainMember<A>) -> DropCounts {
		member.drops()
	}

	fn sealed_below(member: &PlainMember<A>, ctx: &mut impl GuestContext) -> Result<Option<u64>, SdkError> {
		member.sealed_below(ctx)
	}

	fn admit(
		_members: &mut [PlainMember<A>],
		_ctx: &mut impl GuestContext,
		_diffs: &ExtractedDiffs<A>,
		_home: &mut Home<A, Self>,
	) -> Result<(), SdkError> {
		Ok(())
	}

	fn close_change(
		member: &mut PlainMember<A>,
		ctx: &mut impl GuestContext,
		newest: A::Coord,
		home: &mut Home<A, Self>,
	) -> Result<(), SdkError> {
		member.close_change(ctx, newest, home)
	}

	fn on_timer(
		member: &mut PlainMember<A>,
		aggregator: &A,
		ctx: &mut impl GuestContext,
		timer: Timer<'_>,
		home: &mut Home<A, Self>,
	) -> Result<Option<Emitted<A>>, SdkError> {
		member.on_timer(aggregator, ctx, timer, home)
	}

	fn apply<C: GuestContext, V: ChangeView>(
		member: &mut PlainMember<A>,
		aggregator: &A,
		ctx: &mut C,
		change: &V,
		extracted: &mut Option<ExtractedDiffs<A>>,
		home: &mut Home<A, Self>,
	) -> Result<Option<Emitted<A>>, SdkError> {
		member.apply(aggregator, ctx, change, extracted, home)
	}
}
