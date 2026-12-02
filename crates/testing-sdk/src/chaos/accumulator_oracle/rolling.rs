// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice};

use reifydb_core::value::batch::encoded::from_encoded_bytes;
use reifydb_flow_async::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::{Contributions as _, CountedAccumulator, MergeAccumulator, WindowAccumulator, one},
		coord::ByDateTime,
		settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_sdk::flow::operator::{
	view::in_process::InProcessColumnsView,
	windowed::operator::{Contributions, Emit, WindowedOperator},
};
use reifydb_testing_chaos::operator::event::{ChaosBatch, ChaosEvent, Row as CoreRow};
use reifydb_value::value::datetime::DateTime;

use crate::{
	chaos::{
		accumulator_oracle::{Counted, RollingContribution, RollingCoord, RollingGroup, with_oracle_ctx},
		context::ChaosContext,
	},
	rolling_model::{RollingApplied, RollingModel, RollingRules},
};

pub(crate) fn fan_out(batch: &ChaosBatch, mut leg: impl FnMut(&CoreRow, bool)) {
	for event in &batch.events {
		match event {
			ChaosEvent::Insert {
				row,
				..
			} => leg(row, true),
			ChaosEvent::Update {
				pre,
				post,
				..
			} => {
				leg(pre, false);
				leg(post, true);
			}
			ChaosEvent::Remove {
				row,
				..
			} => leg(row, false),
		}
	}
}

fn fold_panes<A>(
	aggregate: &A,
	settings: &WindowSettings<A::Coord>,
	buffer: &BTreeMap<RollingCoord<A>, Counted<A>>,
) -> Counted<A>
where
	A: WindowedOperator,
	A::Accumulator: MergeAccumulator,
{
	let mut folded = CountedAccumulator::new(aggregate.new_accumulator(settings));
	for pane in buffer.values() {
		folded.merge(pane);
	}
	folded
}

pub(crate) fn combine_rolling<A>(
	aggregate: &A,
	settings: &WindowSettings<A::Coord>,
	pane: <RollingCoord<A> as Coord>::Span,
	group: &RollingGroup<A>,
	buffer: &BTreeMap<RollingCoord<A>, Counted<A>>,
) -> Option<A::Output>
where
	A: Emit,
	A::Accumulator: MergeAccumulator,
{
	let value = fold_panes(aggregate, settings, buffer).finalize()?;
	let (newest, _) = buffer.last_key_value()?;
	let end = newest.add_span(pane);
	let span = WindowSpan::new(end.saturating_sub_span(settings.fixed_size()), end);
	aggregate.build_output(group, span, &value)
}

pub(crate) fn rolling_pane<A>(settings: &WindowSettings<A::Coord>) -> <RollingCoord<A> as Coord>::Span
where
	A: WindowedOperator,
{
	settings.pane.expect("a rolling window needs a pane")
}

#[allow(clippy::type_complexity)]
pub(crate) fn rolling_windows<A>(
	aggregate: &A,
	settings: &WindowSettings<ByDateTime>,
	ctx: &ChaosContext,
	batches: &[ChaosBatch],
) -> Vec<(RollingGroup<A>, BTreeMap<RollingCoord<A>, Counted<A>>)>
where
	A: WindowedOperator<Coord = ByDateTime>,
{
	let pane = rolling_pane::<A>(settings);
	let size = settings.fixed_size();
	let mut model: RollingModel<RollingGroup<A>, RollingCoord<A>, RollingContribution<A>> =
		RollingModel::new(RollingRules {
			size,
			drop: settings.drop,
			retract: settings.immutable.unwrap_or(settings.drop),
		});

	let mut panes: BTreeMap<RollingGroup<A>, BTreeMap<RollingCoord<A>, Counted<A>>> = BTreeMap::new();
	for batch in batches {
		for event in &batch.events {
			match event {
				ChaosEvent::Insert {
					row,
					..
				} => {
					if let Some((group, coord, contribution)) =
						extract_rolling(aggregate, ctx, pane, row)
					{
						model.insert(group, row.number, coord, contribution);
					}
				}
				ChaosEvent::Remove {
					row,
					..
				} => {
					if let Some((group, coord, _)) = extract_rolling(aggregate, ctx, pane, row) {
						model.remove(group, row.number, coord);
					}
				}
				ChaosEvent::Update {
					pre,
					post,
					..
				} => {
					let before = extract_rolling(aggregate, ctx, pane, pre);
					let after = extract_rolling(aggregate, ctx, pane, post);
					match (before, after) {
						(
							Some((pre_group, pre_coord, _)),
							Some((group, coord, contribution)),
						) => {
							model.update(
								(pre_group, pre.number, pre_coord),
								(group, post.number, coord, contribution),
							);
						}
						(Some((group, coord, _)), None) => {
							model.remove(group, pre.number, coord)
						}
						(None, Some((group, coord, contribution))) => {
							model.insert(group, post.number, coord, contribution);
						}
						(None, None) => {}
					}
				}
			}
		}
		replay_rolling(aggregate, settings, &mut panes, model.step());
	}

	let drain_ms = i64::try_from(ctx.drain_at_ms).expect("chaos ledger time fits in i64 milliseconds");
	let drain = ByDateTime(DateTime::from_epoch_millis(drain_ms).expect("rolling oracle drain time"));
	if let Some(cutoff) = drain.checked_sub_span(size).map(|cutoff| cutoff.floor_to(pane)) {
		replay_rolling(aggregate, settings, &mut panes, model.advance_cutoff(cutoff));
	}
	panes.into_iter().filter(|(_, panes)| !panes.is_empty()).collect()
}

#[allow(clippy::type_complexity)]
fn replay_rolling<A>(
	aggregate: &A,
	settings: &WindowSettings<A::Coord>,
	panes: &mut BTreeMap<RollingGroup<A>, BTreeMap<RollingCoord<A>, Counted<A>>>,
	applied: Vec<RollingApplied<RollingGroup<A>, RollingCoord<A>, RollingContribution<A>>>,
) where
	A: WindowedOperator,
{
	for leg in applied {
		match leg {
			RollingApplied::Add(group, coord, contribution) => {
				panes.entry(group)
					.or_default()
					.entry(coord)
					.or_insert_with(|| CountedAccumulator::new(aggregate.new_accumulator(settings)))
					.add(one::<Contributions<A>>(contribution).slice());
			}
			RollingApplied::Remove(group, coord, contribution) => {
				if let Some(group_panes) = panes.get_mut(&group)
					&& let Some(accumulator) = group_panes.get_mut(&coord)
				{
					accumulator.remove(one::<Contributions<A>>(contribution).slice());
					if accumulator.is_empty() {
						group_panes.remove(&coord);
					}
				}
			}
			RollingApplied::Cut(group, cutoff) => {
				if let Some(group_panes) = panes.get_mut(&group) {
					group_panes.retain(|coord, _| *coord > cutoff);
				}
			}
		}
	}
}

#[allow(clippy::type_complexity)]
fn extract_rolling<A>(
	aggregate: &A,
	chaos: &ChaosContext,
	pane: <RollingCoord<A> as Coord>::Span,
	row: &CoreRow,
) -> Option<(RollingGroup<A>, RollingCoord<A>, RollingContribution<A>)>
where
	A: WindowedOperator,
{
	let columns = from_encoded_bytes(&row.shape, &[row.number], slice::from_ref(&row.encoded))
		.unwrap_or_else(|err| panic!("oracle row batch failed: {err}"));
	let view = InProcessColumnsView::new(&columns);
	let coord = aggregate
		.coord(&view, &[0])
		.unwrap_or_else(|err| panic!("oracle coord read failed: {err}"))
		.pop()
		.flatten()?;
	let (group, contribution) = with_oracle_ctx(chaos, |ctx| aggregate.extract(ctx, &view, &[0]))
		.unwrap_or_else(|err| panic!("oracle extract read failed: {err}"))
		.pop()
		.flatten()?;
	Some((group, coord.floor_to(pane), contribution))
}
