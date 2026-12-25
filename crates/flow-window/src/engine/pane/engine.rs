// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
	mem::take,
	slice::from_ref,
};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec, decode};
use reifydb_model::{
	interface::change::BatchPlace,
	internal_err,
	key::operator::{
		keyspace::due::RollingAgeOut,
		state::{GroupStateKey, group::GroupId, group_key::IntoGroupStateKey},
	},
	metrics::heap::HeapSize,
	state::{operator_queue::DueOperatorQueue, timer::StateStore},
};
use reifydb_value::{error::ValueError, reifydb_assertions};

use crate::{
	accumulator::{Contribution, CountedAccumulator, WindowAccumulator},
	engine::{
		PaneKey,
		daba::Merge,
		pane::{
			PaneApplied, PaneEngine, PaneFold, PaneGroups, PaneLines, PaneOp, PanePublisher, PaneSpans,
			RollingGroup, RollingIndexEntry, RollingPane, panes::Panes,
		},
	},
	meta::RollingMetaKey,
	state::seal::coord::Coord,
	state_access::{get_classified, set},
};

impl<G, C, A> PaneEngine<G, C, A>
where
	G: Clone + Ord + Hash + Debug + StateCodec,
	C: Coord,
	A: WindowAccumulator,
	RollingPane<CountedAccumulator<A>>: OperatorState,
	RollingIndexEntry<G>: OperatorState,
{
	pub fn queue(spans: PaneSpans<C::Span>, merge: Merge<CountedAccumulator<A>>) -> Self {
		Self {
			fold: PaneFold::Queue,
			merge,
			unmerge: None,
			spans,
			starts: HashMap::new(),
			_pd: PhantomData,
		}
	}

	pub fn running_by(
		spans: PaneSpans<C::Span>,
		merge: Merge<CountedAccumulator<A>>,
		unmerge: fn(&mut CountedAccumulator<A>, &CountedAccumulator<A>),
	) -> Self {
		let mut engine = Self::queue(spans, merge);
		engine.fold = PaneFold::Running;
		engine.unmerge = Some(unmerge);
		engine
	}

	pub fn fold(&self) -> PaneFold {
		self.fold
	}

	pub fn lines(&self, newest: C) -> PaneLines {
		PaneLines::of::<C>(&self.spans, newest)
	}

	pub(crate) fn group_cutoff(&self, newest: u64, cutoff: Option<u64>) -> Option<u64> {
		let own = C::from_order(newest)
			.checked_sub_span(self.spans.lag)
			.and_then(|end| end.checked_sub_span(self.spans.size))
			.map(Coord::to_order);
		match (cutoff, own) {
			(Some(clock), Some(own)) => Some(clock.max(own)),
			(clock, own) => clock.or(own),
		}
	}

	pub(crate) fn admission(
		&self,
		group_id: GroupId,
		newest: Option<u64>,
		cutoff: Option<u64>,
	) -> (Option<PaneLines>, Option<u64>) {
		let newest = match self.starts.get(&group_id) {
			Some(start) => start.newest,
			None => newest,
		};
		match newest {
			Some(newest) => (Some(self.lines(C::from_order(newest))), self.group_cutoff(newest, cutoff)),
			None => (None, cutoff),
		}
	}

	pub fn earliest_age_out(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		Ok(DueOperatorQueue::<RollingAgeOut>::earliest(store)?.map(|key| key.threshold.0))
	}

	pub fn state_keys(&self, groups: &PaneGroups<G, C, Contribution<A>>) -> Vec<GroupStateKey> {
		let mut keys = Vec::new();
		for (group_id, events) in groups.values() {
			keys.push((&RollingMetaKey(*group_id)).into_group_state_key());
			let panes: BTreeSet<u64> = events.panes.iter().copied().map(Coord::to_order).collect();
			for pane in panes {
				keys.push((&PaneKey::new(*group_id, pane)).into_group_state_key());
			}
		}
		keys
	}

	pub fn apply<P>(
		&mut self,
		store: &mut dyn StateStore,
		groups: PaneGroups<G, C, Contribution<A>>,
		order: &[G],
		cutoff: Option<C>,
		new_accumulator: &dyn Fn() -> A,
		publisher: &P,
	) -> Result<PaneApplied<P::Emit>, ValueError>
	where
		P: PanePublisher<G, C, A>,
		RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>: OperatorState + HeapSize,
	{
		reifydb_assertions! {
			let ordered = order.len();
			let grouped = groups.len();
			assert!(
				ordered == grouped && order.iter().all(|group| groups.contains_key(group)),
				"the arrival order must name every rolling group exactly once; a group missing from it \
				 is never applied, while a duplicate or a stray key numbers groups out of arrival \
				 order (order={ordered}, groups={grouped})"
			);
		}
		let place = store.batch_place();
		if !place.continues {
			self.starts.clear();
		}
		let cutoff = cutoff.map(Coord::to_order);
		let mut applied = PaneApplied::default();
		let mut groups = self.resolve_moves::<P>(store, groups, cutoff)?;
		for group in order {
			let Some((group_id, events)) = groups.remove(group) else {
				continue;
			};
			self.apply_group(
				store,
				group,
				group_id,
				events,
				cutoff,
				new_accumulator,
				publisher,
				place,
				&mut applied,
			)?;
		}
		if !applied.withdrawn.is_empty() {
			store.remove_row_number_for_group(&applied.withdrawn)?;
		}
		if !applied.fresh.is_empty() {
			let fresh = take(&mut applied.fresh);
			let ids: Vec<GroupId> = fresh.iter().map(|(group_id, _)| *group_id).collect();
			let numbers = store.get_or_create_row_numbers_for_groups(&ids)?;
			let keys: Vec<RollingMetaKey> = ids.iter().map(|group_id| RollingMetaKey(*group_id)).collect();
			let rows = get_classified::<
				_,
				RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>,
			>(store, &keys)?;
			let mut numbered = Vec::with_capacity(rows.len());
			for (((group_id, at), (number, _)), row) in fresh.into_iter().zip(numbers).zip(rows) {
				let Some(mut row) = row else {
					return internal_err!("a freshly published rolling group has no group row");
				};
				let Some(published) = row.published.as_mut() else {
					return internal_err!(
						"a freshly published rolling group row holds no published row"
					);
				};
				publisher.assign_row_number(&mut applied.emits[at], published, number)?;
				numbered.push((RollingMetaKey(group_id), row));
			}
			set(store, numbered)?;
		}
		if !place.more {
			self.starts.clear();
		}
		Ok(applied)
	}

	pub fn age_out_due<P>(
		&mut self,
		store: &mut dyn StateStore,
		cutoff: C,
		publisher: &P,
	) -> Result<Vec<P::Emit>, ValueError>
	where
		P: PanePublisher<G, C, A>,
		RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>: OperatorState + HeapSize,
	{
		let due = DueOperatorQueue::<RollingAgeOut>::pop_due(store, &cutoff.to_order(), usize::MAX)?;
		let mut applied = PaneApplied::default();
		for (_, index_row) in due {
			let entry = decode::<RollingIndexEntry<G>>(&index_row)?;
			let Some(row) = get_classified::<
				_,
				RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>,
			>(store, from_ref(&RollingMetaKey(entry.group_id)))?
			.remove(0) else {
				return internal_err!("a rolling age out row names a group with no group row");
			};
			if row.is_parked() {
				self.unpark(store, &entry.group, entry.group_id, row, cutoff.to_order())?;
				continue;
			}
			let view = Panes::new(store, entry.group_id, Some((row.oldest, row.newest)));
			self.settle(
				view,
				&entry.group,
				entry.group_id,
				row,
				true,
				None,
				Some(cutoff.to_order()),
				publisher,
				BatchPlace::default(),
				&mut applied,
			)?;
		}
		if !applied.withdrawn.is_empty() {
			store.remove_row_number_for_group(&applied.withdrawn)?;
		}
		Ok(applied.emits)
	}

	#[allow(clippy::too_many_arguments)]
	fn move_admission<P>(
		&self,
		store: &mut dyn StateStore,
		groups: &PaneGroups<G, C, Contribution<A>>,
		cutoff: Option<u64>,
	) -> Result<BTreeMap<u64, bool>, ValueError>
	where
		P: PanePublisher<G, C, A>,
		RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>: OperatorState + HeapSize,
	{
		let mut sides: BTreeMap<u64, (Option<(GroupId, u64)>, Option<(GroupId, u64)>)> = BTreeMap::new();
		for (group_id, events) in groups.values() {
			for ((op, pane), row) in events.ops.iter().zip(&events.panes).zip(&events.rows) {
				match op {
					PaneOp::Leave => {
						sides.entry(*row).or_default().0 = Some((*group_id, pane.to_order()))
					}
					PaneOp::Join => {
						sides.entry(*row).or_default().1 = Some((*group_id, pane.to_order()))
					}
					_ => {}
				}
			}
		}
		if sides.is_empty() {
			return Ok(BTreeMap::new());
		}
		let ids: BTreeSet<GroupId> = sides
			.values()
			.flat_map(|(leave, join)| leave.iter().chain(join.iter()).map(|(group_id, _)| *group_id))
			.collect();
		let keys: Vec<RollingMetaKey> = ids.iter().map(|group_id| RollingMetaKey(*group_id)).collect();
		let rows = get_classified::<_, RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>>(
			store, &keys,
		)?;
		let lines: BTreeMap<GroupId, (Option<PaneLines>, Option<u64>)> = ids
			.into_iter()
			.zip(rows)
			.map(|(group_id, row)| {
				(group_id, self.admission(group_id, row.as_ref().map(|row| row.newest), cutoff))
			})
			.collect();
		let admits = |side: Option<(GroupId, u64)>, retraction: bool| {
			side.is_none_or(|(group_id, pane)| {
				let (lines, admission) = &lines[&group_id];
				PaneLines::admits(lines.as_ref(), *admission, pane, retraction)
			})
		};
		Ok(sides.into_iter()
			.map(|(row, (leave, join))| (row, admits(leave, true) && admits(join, false)))
			.collect())
	}

	fn resolve_moves<P>(
		&self,
		store: &mut dyn StateStore,
		mut groups: PaneGroups<G, C, Contribution<A>>,
		cutoff: Option<u64>,
	) -> Result<PaneGroups<G, C, Contribution<A>>, ValueError>
	where
		P: PanePublisher<G, C, A>,
		RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>: OperatorState + HeapSize,
	{
		let admitted = self.move_admission::<P>(store, &groups, cutoff)?;
		if admitted.is_empty() {
			return Ok(groups);
		}
		for (_, events) in groups.values_mut() {
			let mut refused = false;
			for (op, row) in events.ops.iter_mut().zip(&events.rows) {
				match op {
					PaneOp::Leave if admitted[row] => *op = PaneOp::Remove,
					PaneOp::Leave => refused = true,
					PaneOp::Join if admitted[row] => *op = PaneOp::Insert,
					PaneOp::Join => *op = PaneOp::Held,
					_ => {}
				}
			}
			if refused {
				events.drop_leaves();
			}
		}
		groups.retain(|_, (_, events)| !events.is_empty());
		Ok(groups)
	}
}
