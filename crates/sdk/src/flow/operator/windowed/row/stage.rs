// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_window::{
	engine::tumbling::{home::SlotHome, stage::Stage},
	state::seal::coord::Coord,
};
use reifydb_model::{
	common::WindowRequirements, interface::catalog::flow::OperatorId, metrics::heap::DropCounts,
	operator_with::ApplyWith,
};
use reifydb_value::config::ExtensionParams;

use crate::{
	error::SdkError,
	flow::operator::{
		context::GuestContext,
		timer::Timer,
		view::ChangeView,
		windowed::{member::Scope, operator::WindowedOperator, publish::Emitted, rows::ExtractedDiffs},
	},
};

pub type Home<A, S> = SlotHome<<A as WindowedOperator>::Accumulator, <S as StageMember<A>>::Engine>;

pub trait StageMember<A: WindowedOperator> {
	type Engine: Stage;
	type Member;
}

pub trait DriverStage<A: WindowedOperator>: StageMember<A> + Sized {
	type Window;

	const WINDOW: WindowRequirements;
	const HOUSED_ALONE: bool;

	fn read(scope: Scope, with: &ApplyWith) -> Result<Self::Window, SdkError>;

	fn build(
		operator_id: OperatorId,
		params: &ExtensionParams,
		aggregator: &A,
		window: Self::Window,
	) -> Result<Self::Member, SdkError>;

	fn scope(member: &Self::Member) -> Scope;

	fn state(member: &Self::Member) -> OperatorId;

	fn seals(member: &Self::Member) -> bool;

	fn size(member: &Self::Member) -> <A::Coord as Coord>::Span;

	fn drops(member: &Self::Member) -> DropCounts;

	fn sealed_below(member: &Self::Member, ctx: &mut impl GuestContext) -> Result<Option<u64>, SdkError>;

	fn admit(
		members: &mut [Self::Member],
		ctx: &mut impl GuestContext,
		diffs: &ExtractedDiffs<A>,
		home: &mut Home<A, Self>,
	) -> Result<(), SdkError>;

	fn close_change(
		member: &mut Self::Member,
		ctx: &mut impl GuestContext,
		newest: A::Coord,
		home: &mut Home<A, Self>,
	) -> Result<(), SdkError>;

	fn on_timer(
		member: &mut Self::Member,
		aggregator: &A,
		ctx: &mut impl GuestContext,
		timer: Timer<'_>,
		home: &mut Home<A, Self>,
	) -> Result<Option<Emitted<A>>, SdkError>;

	fn apply<C: GuestContext, V: ChangeView>(
		member: &mut Self::Member,
		aggregator: &A,
		ctx: &mut C,
		change: &V,
		extracted: &mut Option<ExtractedDiffs<A>>,
		home: &mut Home<A, Self>,
	) -> Result<Option<Emitted<A>>, SdkError>;
}
