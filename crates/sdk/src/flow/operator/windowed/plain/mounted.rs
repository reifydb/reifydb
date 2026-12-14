// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::IntoEncodedKey, row::operator::state::StateCodec};
use reifydb_core::{
	common::{WindowNeeds, WindowRequirements, WindowSizeDomain},
	interface::catalog::flow::OperatorId,
	metrics::heap::{HeapSize, OperatorSample},
	operator_with::ApplyWith,
};
use reifydb_flow_async::{operator::state::seal::domain::SealDomain, window::engine::tumbling::home::SlotHome};
use reifydb_value::config::ExtensionParams;

use crate::{
	error::SdkError,
	flow::operator::{
		MountedOperator,
		column::row::Row,
		context::{GuestContext, Windowed},
		timer::Timer,
		view::ChangeView,
		windowed::{
			guest_as_host::GuestAsHost,
			member::{fired_member, member_windows, total_drops},
			operator::{Contribution, Emit, KindSet},
			plain::{PlainDriver, PlainMember, member::PlainWindow},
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
		Some(OperatorSample::default().with_drops(total_drops(self.members.iter().map(PlainMember::drops))))
	}

	fn create(operator_id: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<Self, SdkError> {
		let windows = member_windows(A::NAME, with)?
			.into_iter()
			.map(|(scope, with)| PlainWindow::read(scope, &with))
			.collect::<Result<Vec<_>, SdkError>>()?;
		let aggregator = A::create(operator_id, params)?;
		let members = windows
			.into_iter()
			.map(|window| PlainMember::build(operator_id, params, &aggregator, window))
			.collect::<Result<Vec<_>, SdkError>>()?;
		Ok(Self {
			aggregator,
			members,
		})
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext, timer: Timer<'_>) -> Result<(), SdkError> {
		let Self {
			aggregator,
			members,
		} = self;
		let (member, timer) = fired_member(A::NAME, members, |member| member.scope, &timer)?;
		let mut home = SlotHome::default();
		let emitted = member.on_timer(aggregator, ctx, timer, &mut home)?;
		home.flush(&mut GuestAsHost(ctx))?;
		let Some((inserts, updates, removes)) = emitted else {
			return Ok(());
		};
		Self::emit_batches(ctx, member.scope.target(), &inserts, &updates, &removes)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext, change: impl ChangeView) -> Result<(), SdkError> {
		let Self {
			aggregator,
			members,
		} = self;
		let mut extracted = None;
		let mut home = SlotHome::default();
		for member in members {
			let Some((inserts, updates, removes)) =
				member.apply(aggregator, ctx, &change, &mut extracted, &mut home)?
			else {
				continue;
			};
			Self::emit_batches(ctx, member.scope.target(), &inserts, &updates, &removes)?;
		}
		home.flush(&mut GuestAsHost(ctx))?;
		Ok(())
	}
}
