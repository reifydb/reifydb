// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, fmt::Debug, hash::Hash, mem::take, slice::from_ref};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_model::{
	interface::change::BatchPlace,
	key::operator::{keyspace::due::RollingAgeOut, state::group::GroupId},
	metrics::heap::HeapSize,
	state::{operator_queue::DueOperatorQueue, timer::StateStore},
};
use reifydb_value::error::ValueError;

use crate::{
	accumulator::{Contribution, CountedAccumulator, WindowAccumulator},
	engine::{
		group_hash,
		pane::{
			PaneEngine, PaneLines, RollingGroup, RollingHeld, RollingIndexEntry, RollingPane, panes::Panes,
		},
	},
	meta::RollingMetaKey,
	state::{due::rolling_age_out_key, seal::coord::Coord},
	state_access::{remove, set},
};

impl<G, C, A> PaneEngine<G, C, A>
where
	G: Clone + Ord + Hash + Debug + StateCodec,
	C: Coord,
	A: WindowAccumulator,
	RollingPane<CountedAccumulator<A>>: OperatorState,
	RollingIndexEntry<G>: OperatorState,
{
	#[allow(clippy::too_many_arguments)]
	pub(crate) fn keep_held<P>(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		group_id: GroupId,
		mut row: RollingGroup<CountedAccumulator<A>, P, Contribution<A>>,
		held_changed: bool,
		prior_oldest: Option<u64>,
		cutoff: Option<u64>,
		place: BatchPlace,
	) -> Result<(), ValueError>
	where
		P: Clone,
		RollingGroup<CountedAccumulator<A>, P, Contribution<A>>: OperatorState + HeapSize,
	{
		let armed = match prior_oldest {
			Some(oldest) if held_changed && cutoff.is_some_and(|cutoff| cutoff >= oldest) => {
				Panes::<CountedAccumulator<A>>::new(store, group_id, None).first()?.is_some()
			}
			Some(_) => true,
			None => false,
		};
		if !armed || !place.is_whole() {
			let newest = row.newest;
			self.retain_held(group_id, &mut row.held, newest, cutoff, place);
		}
		if !held_changed {
			return Ok(());
		}
		match row.held_through() {
			Some(through) if !armed => self.park(store, group, group_id, row, prior_oldest, through),
			None if prior_oldest.is_none() => Ok(()),
			_ => set(store, vec![(RollingMetaKey(group_id), row)]),
		}
	}

	pub(crate) fn park<P>(
		&self,
		store: &mut dyn StateStore,
		group: &G,
		group_id: GroupId,
		mut row: RollingGroup<CountedAccumulator<A>, P, Contribution<A>>,
		prior_oldest: Option<u64>,
		through: u64,
	) -> Result<(), ValueError>
	where
		P: Clone,
		RollingGroup<CountedAccumulator<A>, P, Contribution<A>>: OperatorState + HeapSize,
	{
		row.oldest = through;
		self.rearm(store, group, group_id, prior_oldest, through)?;
		set(store, vec![(RollingMetaKey(group_id), row)])
	}

	pub(crate) fn rearm(
		&self,
		store: &mut dyn StateStore,
		group: &G,
		group_id: GroupId,
		prior_oldest: Option<u64>,
		oldest: u64,
	) -> Result<(), ValueError> {
		let hash = group_hash(group)?;
		if let Some(old) = prior_oldest.filter(|old| *old != oldest) {
			DueOperatorQueue::<RollingAgeOut>::remove(store, &[rolling_age_out_key(old, hash)])?;
		}
		let entry = RollingIndexEntry {
			group: group.clone(),
			group_id,
		};
		DueOperatorQueue::<RollingAgeOut>::arm(
			store,
			vec![(rolling_age_out_key(oldest, hash), entry.encode_state()?)],
		)
	}

	pub(crate) fn unpark<P>(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		group_id: GroupId,
		mut row: RollingGroup<CountedAccumulator<A>, P, Contribution<A>>,
		cutoff: u64,
	) -> Result<(), ValueError>
	where
		P: Clone,
		RollingGroup<CountedAccumulator<A>, P, Contribution<A>>: OperatorState + HeapSize,
	{
		let newest = row.newest;
		self.retain_held(group_id, &mut row.held, newest, Some(cutoff), BatchPlace::default());
		if let Some(through) = row.held_through() {
			return self.park(store, group, group_id, row, None, through);
		}
		if row.published.is_none() {
			return remove(store, from_ref(&RollingMetaKey(group_id)));
		}
		row.oldest = newest;
		set(store, vec![(RollingMetaKey(group_id), row)])
	}

	pub(crate) fn retain_held(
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
}
