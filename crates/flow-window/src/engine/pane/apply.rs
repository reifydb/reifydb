// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, fmt::Debug, hash::Hash, mem::take, ops::Bound, slice::from_ref};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_model::{
	interface::change::BatchPlace,
	internal_err,
	key::operator::{keyspace::due::RollingAgeOut, state::group::GroupId},
	metrics::heap::HeapSize,
	state::{operator_queue::DueOperatorQueue, timer::StateStore},
};
use reifydb_value::{error::ValueError, reifydb_assertions};

use crate::{
	accumulator::{AccumulatorEvents, Contribution, CountedAccumulator, WindowAccumulator},
	engine::{
		daba::DabaQueue,
		group_hash,
		pane::{
			ChangeStart, PaneApplied, PaneEngine, PaneEvents, PaneFold, PaneLines, PaneOp, PanePublisher,
			RollingGroup, RollingHeld, RollingIndexEntry, RollingPane, panes::Panes,
		},
	},
	meta::RollingMetaKey,
	state::{due::rolling_age_out_key, seal::coord::Coord},
	state_access::{get_classified, remove, set},
};

impl<G, C, A> PaneEngine<G, C, A>
where
	G: Clone + Ord + Hash + Debug + StateCodec,
	C: Coord,
	A: WindowAccumulator,
	RollingPane<CountedAccumulator<A>>: OperatorState,
	RollingIndexEntry<G>: OperatorState,
{
	pub(crate) fn apply_group<P>(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		group_id: GroupId,
		events: PaneEvents<C, Contribution<A>>,
		cutoff: Option<u64>,
		new_accumulator: &dyn Fn() -> A,
		publisher: &P,
		place: BatchPlace,
		applied: &mut PaneApplied<P::Emit>,
	) -> Result<(), ValueError>
	where
		P: PanePublisher<G, C, A>,
		RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>: OperatorState + HeapSize,
	{
		let mut stored =
			get_classified::<_, RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>>(
				store,
				from_ref(&RollingMetaKey(group_id)),
			)?
			.remove(0);
		let newest = stored.as_ref().map(|row| row.newest);
		let (lines, admission) = self.admission(group_id, newest, cutoff);
		let mut held = stored.as_mut().map(|row| take(&mut row.held)).unwrap_or_default();
		if !place.is_whole() {
			let start = self.starts.entry(group_id).or_insert_with(|| ChangeStart {
				newest,
				held: BTreeMap::new(),
			});
			for (row_number, record) in take(&mut start.held) {
				held.entry(row_number).or_insert(record);
			}
		}
		let mut held_changed = false;
		let mut panes: BTreeMap<u64, AccumulatorEvents<A::Contributions>> = BTreeMap::new();
		let PaneEvents {
			ops,
			panes: coords,
			rows,
			xs,
		} = events;
		let mut pending: Option<(C, Contribution<A>)> = None;
		for (((op, pane), row_number), contribution) in ops.into_iter().zip(coords).zip(rows).zip(xs) {
			match (op, pending.take()) {
				(PaneOp::UpdatePre, None) => pending = Some((pane, contribution)),
				(PaneOp::UpdatePost, None)
				| (
					PaneOp::Insert
					| PaneOp::Remove
					| PaneOp::UpdatePre
					| PaneOp::Leave
					| PaneOp::Join
					| PaneOp::Held,
					Some(_),
				) => {
					return internal_err!(
						"a rolling update in group {group_id:?} must be an update pre followed right \
						 away by its update post"
					);
				}
				(PaneOp::Insert, None) => {
					let pane = pane.to_order();
					if PaneLines::admits(lines.as_ref(), admission, pane, false) {
						panes.entry(pane).or_default().add(contribution);
						held_changed |= held.remove(&row_number).is_some();
					} else {
						applied.sealed_drops += 1;
						if PaneLines::admits(lines.as_ref(), admission, pane, true) {
							held.entry(row_number)
								.or_insert(RollingHeld {
									held: None,
									seen: pane,
								})
								.seen = pane;
							held_changed = true;
						}
					}
				}
				(PaneOp::Held, None) => {
					let pane = pane.to_order();
					applied.sealed_drops += 1;
					if PaneLines::admits(lines.as_ref(), admission, pane, true) {
						held.entry(row_number)
							.or_insert(RollingHeld {
								held: None,
								seen: pane,
							})
							.seen = pane;
						held_changed = true;
					}
				}
				(PaneOp::Leave | PaneOp::Join, None) => {
					return internal_err!(
						"a rolling move reached group {group_id:?} before it was resolved"
					);
				}
				(PaneOp::Remove, None) => {
					let pane = pane.to_order();
					if !PaneLines::admits(lines.as_ref(), admission, pane, true) {
						applied.immutable_drops += 1;
					} else if let Some(record) = held.remove(&row_number) {
						held_changed = true;
						if let Some((at, value)) = record.held.filter(|(at, _)| {
							PaneLines::admits(lines.as_ref(), admission, *at, true)
						}) {
							panes.entry(at).or_default().remove(value);
						}
					} else {
						panes.entry(pane).or_default().remove(contribution);
					}
				}
				(PaneOp::UpdatePost, Some(pre)) => {
					let (pre_pane, post_pane) = (pre.0.to_order(), pane.to_order());
					if !PaneLines::admits(lines.as_ref(), admission, pre_pane, true) {
						applied.immutable_drops += 1;
						held.entry(row_number)
							.or_insert_with(|| RollingHeld {
								held: Some((pre_pane, pre.1)),
								seen: post_pane,
							})
							.seen = post_pane;
						held_changed = true;
					} else if !PaneLines::admits(lines.as_ref(), admission, post_pane, false) {
						applied.sealed_drops += 1;
						held.entry(row_number)
							.or_insert_with(|| RollingHeld {
								held: Some((pre_pane, pre.1)),
								seen: post_pane,
							})
							.seen = post_pane;
						held_changed = true;
					} else {
						match held.remove(&row_number) {
							Some(record) => {
								held_changed = true;
								if let Some((at, value)) =
									record.held.filter(|(at, _)| {
										PaneLines::admits(
											lines.as_ref(),
											admission,
											*at,
											true,
										)
									}) {
									panes.entry(at).or_default().remove(value);
								}
							}
							None => panes.entry(pre_pane).or_default().remove(pre.1),
						}
						panes.entry(post_pane).or_default().add(contribution);
					}
				}
			}
		}
		if pending.is_some() {
			return internal_err!("a rolling update pre in group {group_id:?} has no update post");
		}
		if panes.is_empty() {
			if let Some(mut row) = stored {
				if !place.is_whole() {
					self.retain_held(group_id, &mut held, row.newest, cutoff, place);
				}
				if held_changed {
					row.held = held;
					set(store, vec![(RollingMetaKey(group_id), row)])?;
				}
			} else if place.more {
				self.starts.entry(group_id).and_modify(|start| start.held = held);
			}
			return Ok(());
		}
		let prior_oldest = stored.as_ref().map(|row| row.oldest);
		let bounds = stored.as_ref().map(|row| (row.oldest, row.newest));
		let mut row = stored.unwrap_or_else(|| RollingGroup {
			newest: 0,
			oldest: 0,
			crossed: None,
			running: None,
			queue: DabaQueue::default(),
			published: None,
			held: BTreeMap::new(),
		});
		row.held = held;
		let mut view = Panes::new(store, group_id, bounds);
		let mut touched = false;
		for (pane, events) in panes {
			let before = view.get(pane)?;
			let mut accumulator = before
				.as_ref()
				.map(|row| row.pane.clone())
				.unwrap_or_else(|| CountedAccumulator::new(new_accumulator()));
			if !accumulator.apply(&events).touched {
				continue;
			}
			touched = true;
			if row.crossed.is_some_and(|crossed| pane <= crossed) {
				let Some(unmerge) = self.unmerge else {
					return internal_err!(
						"queued rolling pane {pane} changed after it entered the queue"
					);
				};
				if let Some(before) = before.as_ref().filter(|before| !before.pane.is_empty())
					&& let Some(running) = row.running.as_mut()
				{
					unmerge(running, &before.pane);
				}
				if !accumulator.is_empty() {
					row.running = Some(self.merge.merged(row.running.take(), &accumulator));
				}
			}
			row.newest = row.newest.max(pane);
			view.put(
				pane,
				(!accumulator.is_empty()).then_some(RollingPane {
					pane: accumulator,
					partial: None,
				}),
			);
		}
		if !touched {
			if !place.is_whole() {
				let newest = row.newest;
				self.retain_held(group_id, &mut row.held, newest, cutoff, place);
			}
			if held_changed {
				let store = view.flush()?;
				set(store, vec![(RollingMetaKey(group_id), row)])?;
			}
			return Ok(());
		}
		self.settle(
			view,
			group,
			group_id,
			row,
			prior_oldest.is_some(),
			prior_oldest,
			cutoff,
			publisher,
			place,
			applied,
		)
	}

	fn retain_held(
		&mut self,
		group_id: GroupId,
		held: &mut BTreeMap<u64, RollingHeld<Contribution<A>>>,
		newest: u64,
		cutoff: Option<u64>,
		place: BatchPlace,
	) {
		let lines = self.lines(C::from_order(newest));
		let admission = self.group_cutoff(newest, cutoff);
		let admits = |record: &RollingHeld<Contribution<A>>| {
			PaneLines::admits(Some(&lines), admission, record.seen, true)
				|| record
					.held
					.as_ref()
					.is_some_and(|(at, _)| PaneLines::admits(Some(&lines), admission, *at, true))
		};
		if !place.more {
			held.retain(|_, record| admits(record));
			return;
		}
		let (kept, left) = take(held).into_iter().partition(|(_, record)| admits(record));
		*held = kept;
		self.starts.entry(group_id).and_modify(|start| start.held = left);
	}

	#[allow(clippy::too_many_arguments)]
	pub(crate) fn settle<P>(
		&mut self,
		mut view: Panes<'_, CountedAccumulator<A>>,
		group: &G,
		group_id: GroupId,
		mut row: RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>,
		existed: bool,
		prior_oldest: Option<u64>,
		cutoff: Option<u64>,
		publisher: &P,
		place: BatchPlace,
		applied: &mut PaneApplied<P::Emit>,
	) -> Result<(), ValueError>
	where
		P: PanePublisher<G, C, A>,
		RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>: OperatorState + HeapSize,
	{
		let lines = self.lines(C::from_order(row.newest));
		let admission = self.group_cutoff(row.newest, cutoff);
		let newest = row.newest;
		self.retain_held(group_id, &mut row.held, newest, cutoff, place);
		if let Some(cutoff) = admission {
			for (pane, value) in view.scan(Bound::Unbounded, Bound::Included(cutoff))? {
				view.put(pane, None);
				if row.crossed.is_some_and(|crossed| pane <= crossed) {
					match self.unmerge {
						Some(unmerge) => {
							if let Some(running) = row.running.as_mut() {
								unmerge(running, &value.pane);
							}
						}
						None => row.queue.pop(self.merge, &mut view)?,
					}
				}
			}
		}
		let through = match self.fold {
			PaneFold::Running => lines.output,
			PaneFold::Queue if place.more => None,
			PaneFold::Queue => lines.queue,
		};
		if let Some(through) = through
			&& row.crossed.is_none_or(|crossed| through > crossed)
		{
			let start = row.crossed.map_or(Bound::Unbounded, Bound::Excluded);
			for (pane, value) in view.scan(start, Bound::Included(through))? {
				match self.fold {
					PaneFold::Running => {
						row.running = Some(self.merge.merged(row.running.take(), &value.pane))
					}
					PaneFold::Queue => {
						let mut compacted = value.pane;
						(self.merge.compact)(&mut compacted);
						row.queue.push(self.merge, &mut view, pane, &compacted)?;
					}
				}
			}
			row.crossed = Some(through);
		}
		let oldest = view.first()?;
		let value = match oldest {
			None => None,
			Some(oldest) => match self.fold {
				PaneFold::Running => row.running.clone().filter(|running| !running.is_empty()),
				PaneFold::Queue => {
					let mut total = row.queue.query(self.merge, &mut view, Some(oldest))?;
					if let Some(output) = lines.output {
						let start = row.crossed.map_or(Bound::Unbounded, Bound::Excluded);
						for (_, open) in view.scan(start, Bound::Included(output))? {
							total = Some(self.merge.merged(total, &open.pane));
						}
					}
					total
				}
			},
		};
		reifydb_assertions! {
			let newest = row.newest;
			let outside = view.staged().find(|pane| oldest.is_none_or(|oldest| *pane < oldest) || *pane > newest);
			assert!(
				outside.is_none(),
				"rolling pane {outside:?} is written outside its group row bounds {oldest:?}..={newest}; a \
				 later scan skips the store on those bounds and would never fold or age that pane"
			);
		}
		let store = view.flush()?;
		let hash = group_hash(group)?;
		row.published = publisher.publish(
			store,
			group,
			group_id,
			C::from_order(row.newest),
			row.published.take(),
			value.as_ref().map(CountedAccumulator::inner),
			applied,
		)?;
		let oldest = match oldest {
			Some(oldest) => oldest,
			None => {
				let free = row.newest;
				if cutoff.is_some_and(|cutoff| cutoff >= free) {
					if let Some(old) = prior_oldest {
						DueOperatorQueue::<RollingAgeOut>::remove(
							store,
							&[rolling_age_out_key(old, hash)],
						)?;
					}
					if row.published.is_some() {
						return set(store, vec![(RollingMetaKey(group_id), row)]);
					}
					if existed {
						remove(store, from_ref(&RollingMetaKey(group_id)))?;
					}
					return Ok(());
				}
				free
			}
		};
		row.oldest = oldest;
		if prior_oldest != Some(oldest) {
			if let Some(old) = prior_oldest {
				DueOperatorQueue::<RollingAgeOut>::remove(store, &[rolling_age_out_key(old, hash)])?;
			}
			DueOperatorQueue::<RollingAgeOut>::arm(
				store,
				vec![(
					rolling_age_out_key(oldest, hash),
					RollingIndexEntry {
						group: group.clone(),
						group_id,
					}
					.encode_state()?,
				)],
			)?;
		}
		set(store, vec![(RollingMetaKey(group_id), row)])
	}
}
