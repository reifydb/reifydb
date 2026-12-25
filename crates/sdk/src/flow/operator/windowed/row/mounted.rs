// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::{EncodedKey, IntoEncodedKey};
use reifydb_flow_window::{
	driver::rows::WindowDiff,
	engine::tumbling::home::{SlotHome, cell::outlives},
	state::seal::domain::SealDomain,
};
use reifydb_model::{
	common::WindowRequirements, interface::catalog::flow::OperatorId, metrics::heap::OperatorSample,
	operator_with::ApplyWith, state::timer::TimerKind,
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
			hooks::group_identity,
			member::{fired_member, member_windows, total_drops},
			operator::WindowedOperator,
			row::{
				Housing, RowDriver,
				stage::{DriverStage, Home},
			},
			rows::SdkRows,
			window_engine_config,
		},
	},
};

impl<A, S> MountedOperator for RowDriver<A, S>
where
	A: WindowedOperator + 'static,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	S: DriverStage<A>,
	S::Member: Send + Sync,
{
	type Class = Windowed;

	const WINDOW: WindowRequirements = S::WINDOW;

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(total_drops(self.members.iter().map(S::drops))))
	}

	fn create(operator_id: OperatorId, params: &ExtensionParams, with: &ApplyWith) -> Result<Self, SdkError> {
		let windows = member_windows(A::NAME, with)?
			.into_iter()
			.map(|(scope, with)| S::read(scope, &with))
			.collect::<Result<Vec<_>, SdkError>>()?;
		let aggregator = A::create(operator_id, params)?;
		let members = windows
			.into_iter()
			.map(|window| S::build(operator_id, params, &aggregator, window))
			.collect::<Result<Vec<_>, SdkError>>()?;
		let cells = (members.len() >= 2 || S::HOUSED_ALONE).then(|| {
			let longest =
				members.iter().filter(|member| S::seals(member)).max_by_key(|member| S::size(member));
			Housing {
				family: window_engine_config(params).family(),
				longest: longest.map(S::state),
				outlives: longest.map(|longest| {
					outlives::<A::Coord>(
						S::size(longest),
						members.iter()
							.map(|member| (S::state(member), S::size(member)))
							.collect(),
					)
				}),
			}
		});
		Ok(Self {
			aggregator,
			members,
			cells,
			newest: None,
		})
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext, timer: Timer<'_>) -> Result<(), SdkError> {
		if timer.kind == TimerKind::CellClose {
			return self.close_cells(ctx);
		}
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
		let (member, timer) = fired_member(A::NAME, members, S::scope, &timer)?;
		let emitted = S::on_timer(member, aggregator, ctx, timer, &mut home)?;
		home.flush::<A::Coord>(&mut GuestAsHost(ctx))?;
		let Some((inserts, updates, removes)) = emitted else {
			return Ok(());
		};
		Self::emit_batches(ctx, S::scope(member).target(), &inserts, &updates, &removes)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext, change: impl ChangeView) -> Result<(), SdkError> {
		let Self {
			aggregator,
			members,
			cells,
			newest,
		} = self;
		let mut extracted = None;
		let mut home = SlotHome::default();
		if let Some(housing) = cells {
			home = SlotHome::cell(housing.family, housing.longest).with_outlives(housing.outlives.clone());
			let diffs = extracted.insert(SdkRows::new(aggregator, ctx, &change).extract()?);
			let pairs: Vec<(Hash128, EncodedKey)> =
				diffs.iter().flat_map(WindowDiff::groups).map(group_identity).collect();
			home.preload::<A::Coord>(&mut GuestAsHost(ctx), pairs)?;
			S::admit(members, ctx, diffs, &mut home)?;
		}
		for member in members.iter_mut() {
			let Some((inserts, updates, removes)) =
				S::apply(member, aggregator, ctx, &change, &mut extracted, &mut home)?
			else {
				continue;
			};
			Self::emit_batches(ctx, S::scope(member).target(), &inserts, &updates, &removes)?;
		}
		if !A::Coord::arms_timer() {
			let place = ctx.batch_place();
			let earlier = newest.take().filter(|_| place.continues);
			*newest = extracted.iter().flatten().filter_map(WindowDiff::newest).max().max(earlier);
			if !place.more
				&& let Some(newest) = newest.take()
			{
				for member in members {
					S::close_change(member, ctx, newest, &mut home)?;
				}
			}
		}
		home.flush::<A::Coord>(&mut GuestAsHost(ctx))?;
		Ok(())
	}
}

impl<A, S> RowDriver<A, S>
where
	A: WindowedOperator + 'static,
	A::Output: Row,
	for<'a> &'a A::GroupKey: IntoEncodedKey,
	S: DriverStage<A>,
{
	fn close_cells(&mut self, ctx: &mut impl GuestContext) -> Result<(), SdkError> {
		let Some(housing) = &self.cells else {
			return Err(SdkError::OperatorError(format!(
				"{}: a cell close timer fired on a window that keeps no cells",
				A::NAME
			)));
		};
		let mut home: Home<A, S> = SlotHome::cell(housing.family, housing.longest);
		for member in &self.members {
			if let Some(below) = S::sealed_below(member, ctx)? {
				home.seal_member_below(S::state(member), below);
			}
		}
		home.close_scanned::<A::Coord>(&mut GuestAsHost(ctx))?;
		Ok(())
	}
}
