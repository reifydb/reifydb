// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::marker::PhantomData;

use reifydb_codec::{
	key::encoded::{EncodedKey, IntoEncodedKey},
	row::operator::state::StateCodec,
};
use reifydb_core::{
	common::{WindowNeeds, WindowRequirements, WindowSizeDomain},
	interface::catalog::flow::OperatorId,
	metrics::heap::{HeapSize, OperatorSample},
	operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_flow_async::{
	operator::state::seal::domain::SealDomain,
	window::{
		driver::{hooks::WindowHooks, rows::WindowDiff},
		engine::tumbling::home::{SlotHome, cell::outlives},
	},
};
use reifydb_value::{config::ExtensionParams, util::hash::Hash128};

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
			hooks::SdkHooks,
			member::{fired_member, member_windows, total_drops},
			operator::{Contribution, Emit, KindSet},
			row::{Housing, PlainMember, RowDriver, member::PlainWindow},
			rows::SdkRows,
			window_engine_config,
		},
	},
};

impl<A> MountedOperator for RowDriver<A>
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
		let cells = (members.len() >= 2).then(|| {
			let longest = members
				.iter()
				.filter(|member| member.seal_span.is_some())
				.max_by_key(|member| member.settings.fixed_size());
			Housing {
				family: window_engine_config(params).family(),
				longest: longest.map(|member| member.state),
				outlives: longest.map(|longest| {
					outlives::<A::Coord>(
						longest.settings.fixed_size(),
						members.iter()
							.map(|member| (member.state, member.settings.fixed_size()))
							.collect(),
					)
				}),
			}
		});
		Ok(Self {
			aggregator,
			members,
			cells,
			stage: PhantomData,
		})
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext, timer: Timer<'_>) -> Result<(), SdkError> {
		let Self {
			aggregator,
			members,
			cells,
			..
		} = self;
		let mut home = match cells {
			Some(housing) => {
				SlotHome::cell(housing.family, housing.longest).with_outlives(housing.outlives.clone())
			}
			None => SlotHome::default(),
		};
		let fired = fired_member(A::NAME, members, |member| member.scope, &timer)?.0.state;
		if timer.kind == TimerKind::Seal && cells.as_ref().is_some_and(|housing| housing.longest == Some(fired))
		{
			for member in members.iter().filter(|member| member.state != fired) {
				if let Some(below) = member.sealed_below(ctx)? {
					home.seal_member_below(member.state, below);
				}
			}
		}
		let (member, timer) = fired_member(A::NAME, members, |member| member.scope, &timer)?;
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
			cells,
			..
		} = self;
		let mut extracted = None;
		let mut home = SlotHome::default();
		if let (Some(housing), Some(first)) = (cells, members.first()) {
			home = SlotHome::cell(housing.family, housing.longest).with_outlives(housing.outlives.clone());
			let diffs = extracted.insert(SdkRows::new(aggregator, ctx, &change).extract()?);
			let hooks = SdkHooks::new(aggregator, &first.settings);
			let pairs: Vec<(Hash128, EncodedKey)> = diffs
				.iter()
				.flat_map(WindowDiff::groups)
				.map(|group| hooks.group_identity(group))
				.collect();
			home.preload(&mut GuestAsHost(ctx), pairs)?;
		}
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
