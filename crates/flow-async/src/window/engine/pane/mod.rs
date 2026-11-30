// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
	mem::take,
	ops::Bound::{self, Excluded, Included, Unbounded},
	slice::from_ref,
};

use reifydb_codec::{
	key::encode_u64_asc,
	row::operator::state::{OperatorState, StateCodec, decode},
};
use reifydb_core::{
	internal_err,
	key::operator::{
		keyspace::due::RollingAgeOut,
		state::{GroupId, GroupStateKey, GroupStateRange, IntoGroupStateKey, KeyspaceId},
	},
	metrics::heap::HeapSize,
	state::timer::StateStore,
};
use reifydb_macro::operator_state;
use reifydb_value::{error::ValueError, reifydb_assertions, value::row_number::RowNumber};

use crate::{
	operator::{
		state::{
			due::{DueIndex, due_drop, rolling_age_out_key},
			seal::coord::Coord,
		},
		state_access::{get_classified, remove, set},
	},
	window::{
		accumulator::{
			AccumulatorEvents, Contribution, CountedAccumulator, UnmergeAccumulator, WindowAccumulator,
		},
		engine::{
			EmitKind, PaneKey,
			daba::{DabaPanes, DabaQueue, Merge},
			group_hash,
		},
		meta::{RollingMetaKey, RollingPublished},
	},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaneFold {
	Running,
	Queue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaneOp {
	Insert,
	Remove,
	UpdatePre,
	UpdatePost,
	Leave,
	Join,
	Held,
}

pub struct PaneEvents<C, X> {
	ops: Vec<PaneOp>,
	panes: Vec<C>,
	rows: Vec<u64>,
	xs: Vec<X>,
}

impl<C, X> Default for PaneEvents<C, X> {
	fn default() -> Self {
		Self {
			ops: Vec::new(),
			panes: Vec::new(),
			rows: Vec::new(),
			xs: Vec::new(),
		}
	}
}

impl<C, X> PaneEvents<C, X> {
	fn push(&mut self, op: PaneOp, pane: C, row: u64, x: X) {
		self.ops.push(op);
		self.panes.push(pane);
		self.rows.push(row);
		self.xs.push(x);
	}

	pub fn insert(&mut self, pane: C, row: u64, x: X) {
		self.push(PaneOp::Insert, pane, row, x);
	}

	pub fn remove(&mut self, pane: C, row: u64, x: X) {
		self.push(PaneOp::Remove, pane, row, x);
	}

	pub fn update(&mut self, row: u64, pre: (C, X), post: (C, X)) {
		self.push(PaneOp::UpdatePre, pre.0, row, pre.1);
		self.push(PaneOp::UpdatePost, post.0, row, post.1);
	}

	pub fn leave(&mut self, pane: C, row: u64, x: X) {
		self.push(PaneOp::Leave, pane, row, x);
	}

	pub fn join(&mut self, pane: C, row: u64, x: X) {
		self.push(PaneOp::Join, pane, row, x);
	}

	pub fn is_empty(&self) -> bool {
		self.ops.is_empty()
	}

	fn drop_leaves(&mut self) {
		let mut kept = 0;
		for at in 0..self.ops.len() {
			if self.ops[at] != PaneOp::Leave {
				self.ops.swap(kept, at);
				self.panes.swap(kept, at);
				self.rows.swap(kept, at);
				self.xs.swap(kept, at);
				kept += 1;
			}
		}
		self.ops.truncate(kept);
		self.panes.truncate(kept);
		self.rows.truncate(kept);
		self.xs.truncate(kept);
	}
}

#[derive(Clone, Copy, Debug)]
pub struct PaneSpans<Span> {
	pub size: Span,
	pub lag: Span,
	pub drop: Span,
	pub retract: Span,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PaneLines {
	pub output: Option<u64>,
	pub queue: Option<u64>,
	pub seal: u64,
	pub retract: u64,
}

impl PaneLines {
	pub fn of<C: Coord>(spans: &PaneSpans<C::Span>, newest: C) -> Self {
		let output = newest.checked_sub_span(spans.lag).map(Coord::to_order);
		let queue_below = newest.saturating_sub_span(spans.drop.max(spans.retract)).to_order();
		Self {
			output,
			queue: queue_below.checked_sub(1).zip(output).map(|(queue, output)| queue.min(output)),
			seal: newest.saturating_sub_span(spans.drop).to_order(),
			retract: newest.saturating_sub_span(spans.retract).to_order(),
		}
	}

	pub fn admits(lines: Option<&Self>, cutoff: Option<u64>, pane: u64, retraction: bool) -> bool {
		if cutoff.is_some_and(|cutoff| pane <= cutoff) {
			return false;
		}
		lines.is_none_or(|lines| {
			if retraction {
				pane >= lines.retract
			} else {
				pane >= lines.seal
			}
		})
	}
}

#[operator_state]
#[derive(Clone, Debug)]
pub struct RollingHeld<X> {
	pub held: Option<(u64, X)>,
	pub seen: u64,
}

impl<X: HeapSize> HeapSize for RollingHeld<X> {
	fn heap_size(&self) -> usize {
		self.held.heap_size()
	}
}

#[operator_state]
#[derive(Clone, Debug)]
pub struct RollingGroup<A, P, X> {
	pub newest: u64,
	pub oldest: u64,
	pub crossed: Option<u64>,
	pub running: Option<A>,
	pub queue: DabaQueue<A>,
	pub published: Option<P>,
	pub held: BTreeMap<u64, RollingHeld<X>>,
}

impl<A: HeapSize, P: HeapSize, X: HeapSize> HeapSize for RollingGroup<A, P, X> {
	fn heap_size(&self) -> usize {
		self.running.heap_size() + self.queue.heap_size() + self.published.heap_size() + self.held.heap_size()
	}
}

#[operator_state]
#[derive(Clone, Debug)]
pub struct RollingPane<A> {
	pub pane: A,
	pub partial: Option<A>,
}

impl<A: HeapSize> HeapSize for RollingPane<A> {
	fn heap_size(&self) -> usize {
		self.pane.heap_size() + self.partial.heap_size()
	}
}

#[operator_state]
#[derive(Clone)]
pub struct RollingIndexEntry<G> {
	group: G,
	group_id: GroupId,
}

pub struct RollingEmit<G, K, O> {
	pub group: G,
	pub group_id: GroupId,
	pub prior: Option<RollingPublished<K, O>>,
	pub post: Option<RollingPublished<K, O>>,
}

impl<G, K, O> RollingEmit<G, K, O> {
	pub fn kind(&self) -> Option<EmitKind> {
		match (&self.prior, &self.post) {
			(None, Some(_)) => Some(EmitKind::Insert),
			(Some(_), Some(_)) => Some(EmitKind::Update),
			(Some(_), None) => Some(EmitKind::Remove),
			(None, None) => None,
		}
	}
}

pub struct PaneApplied<E> {
	pub emits: Vec<E>,
	pub sealed_drops: u64,
	pub immutable_drops: u64,
	pub withdrawn: Vec<GroupId>,
	pub fresh: Vec<(GroupId, usize)>,
}

impl<E> Default for PaneApplied<E> {
	fn default() -> Self {
		Self {
			emits: Vec::new(),
			sealed_drops: 0,
			immutable_drops: 0,
			withdrawn: Vec::new(),
			fresh: Vec::new(),
		}
	}
}

pub type PaneGroups<G, C, X> = BTreeMap<G, (GroupId, PaneEvents<C, X>)>;

pub trait PanePublisher<G, C, A> {
	type Published: Clone;
	type Emit;

	#[allow(clippy::too_many_arguments)]
	fn publish(
		&self,
		store: &mut dyn StateStore,
		group: &G,
		group_id: GroupId,
		newest: C,
		prior: Option<Self::Published>,
		value: Option<&A>,
		applied: &mut PaneApplied<Self::Emit>,
	) -> Result<Option<Self::Published>, ValueError>;

	fn assign_row_number(
		&self,
		emit: &mut Self::Emit,
		published: &mut Self::Published,
		row: RowNumber,
	) -> Result<(), ValueError>;
}

struct Panes<'s, A> {
	store: &'s mut dyn StateStore,
	group: GroupId,
	stored: Option<(u64, u64)>,
	overlay: BTreeMap<u64, Option<RollingPane<A>>>,
	loaded: BTreeSet<u64>,
}

fn pane_range(group: GroupId, start: Bound<u64>, end: Bound<u64>) -> GroupStateRange {
	let bytes = |bound: Bound<u64>| bound.map(|pane| encode_u64_asc(pane).to_vec());
	GroupStateRange::Keyspace {
		group,
		keyspace: KeyspaceId::ROLLING_PANE,
		start: bytes(start),
		end: bytes(end),
	}
}

fn pane_of(key: &GroupStateKey) -> Result<u64, ValueError> {
	match PaneKey::decode(key) {
		Some((_, pane)) => Ok(pane),
		None => internal_err!("a rolling pane row carries no pane order"),
	}
}

fn misses(start: Bound<u64>, end: Bound<u64>, oldest: u64, newest: u64) -> bool {
	let before = match end {
		Included(end) => end < oldest,
		Excluded(end) => end <= oldest,
		Unbounded => false,
	};
	let after = match start {
		Included(start) => start > newest,
		Excluded(start) => start >= newest,
		Unbounded => false,
	};
	before || after
}

fn is_ordered(start: Bound<u64>, end: Bound<u64>) -> bool {
	match (start, end) {
		(Included(s), Included(e)) => s <= e,
		(Included(s), Excluded(e)) | (Excluded(s), Included(e)) => s < e,
		(Excluded(s), Excluded(e)) => s.saturating_add(1) < e,
		_ => true,
	}
}

impl<'s, A> Panes<'s, A>
where
	A: WindowAccumulator,
	RollingPane<A>: OperatorState,
{
	fn new(store: &'s mut dyn StateStore, group: GroupId, stored: Option<(u64, u64)>) -> Self {
		Self {
			store,
			group,
			stored,
			overlay: BTreeMap::new(),
			loaded: BTreeSet::new(),
		}
	}

	fn get(&mut self, pane: u64) -> Result<Option<RollingPane<A>>, ValueError> {
		if let Some(row) = self.overlay.get(&pane) {
			return Ok(row.clone());
		}
		let row = get_classified::<_, RollingPane<A>>(self.store, from_ref(&PaneKey::new(self.group, pane)))?
			.remove(0);
		if row.is_some() {
			self.loaded.insert(pane);
		}
		Ok(row)
	}

	fn put(&mut self, pane: u64, row: Option<RollingPane<A>>) {
		self.overlay.insert(pane, row);
	}

	fn scan(&mut self, start: Bound<u64>, end: Bound<u64>) -> Result<BTreeMap<u64, RollingPane<A>>, ValueError> {
		let mut out = BTreeMap::new();
		if !is_ordered(start, end) {
			return Ok(out);
		}
		let stored = match self.stored {
			Some((oldest, newest)) if misses(start, end, oldest, newest) => Vec::new(),
			_ => self.store.state_page(pane_range(self.group, start, end), None)?,
		};
		for (key, row) in stored {
			let pane = pane_of(&key)?;
			if self.overlay.contains_key(&pane) {
				continue;
			}
			self.store.state_classify(&key, Some(row.byte_size()));
			self.loaded.insert(pane);
			out.insert(pane, decode::<RollingPane<A>>(&row)?);
		}
		for (pane, row) in self.overlay.range((start, end)) {
			if let Some(row) = row {
				out.insert(*pane, row.clone());
			}
		}
		Ok(out)
	}

	fn first(&mut self) -> Result<Option<u64>, ValueError> {
		let deleted = self.overlay.values().filter(|row| row.is_none()).count();
		let mut stored = None;
		for (key, _) in
			self.store.state_page(pane_range(self.group, Unbounded, Unbounded), Some(deleted + 1))?
		{
			let pane = pane_of(&key)?;
			if !matches!(self.overlay.get(&pane), Some(None)) {
				stored = Some(pane);
				break;
			}
		}
		let staged = self.overlay.iter().find(|(_, row)| row.is_some()).map(|(pane, _)| *pane);
		Ok(match (stored, staged) {
			(Some(stored), Some(staged)) => Some(stored.min(staged)),
			(stored, staged) => stored.or(staged),
		})
	}

	#[cfg(reifydb_assertions)]
	fn staged(&self) -> impl Iterator<Item = u64> + '_ {
		self.overlay.iter().filter(|(_, row)| row.is_some()).map(|(pane, _)| *pane)
	}

	fn flush(self) -> Result<&'s mut dyn StateStore, ValueError> {
		let Self {
			store,
			group,
			stored: _,
			overlay,
			loaded,
		} = self;
		let mut sets = Vec::new();
		let mut removes = Vec::new();
		for (pane, row) in overlay {
			let key = (&PaneKey::new(group, pane)).into_group_state_key();
			match row {
				Some(row) => {
					if !loaded.contains(&pane) {
						store.state_classify(&key, None);
					}
					sets.push((key, row.encode_state()?));
				}
				None if loaded.contains(&pane) => removes.push(key),
				None => {}
			}
		}
		if !sets.is_empty() {
			store.state_set(sets)?;
		}
		if !removes.is_empty() {
			store.state_remove(&removes)?;
		}
		Ok(store)
	}
}

impl<A> DabaPanes<A> for Panes<'_, A>
where
	A: WindowAccumulator,
	RollingPane<A>: OperatorState,
{
	fn value(&mut self, merge: Merge<A>, pane: u64) -> Result<A, ValueError> {
		match self.get(pane)? {
			Some(mut row) => {
				(merge.compact)(&mut row.pane);
				Ok(row.pane)
			}
			None => internal_err!("the rolling queue names pane {pane}, which holds no row"),
		}
	}

	fn partial(&mut self, pane: u64) -> Result<A, ValueError> {
		match self.get(pane)?.and_then(|row| row.partial) {
			Some(partial) => Ok(partial),
			None => internal_err!(
				"the rolling queue reads a partial of pane {pane} that was never converted"
			),
		}
	}

	fn set_partial(&mut self, merge: Merge<A>, pane: u64, partial: A) -> Result<(), ValueError> {
		let Some(mut row) = self.get(pane)? else {
			return internal_err!("the rolling queue converts pane {pane}, which holds no row");
		};
		(merge.compact)(&mut row.pane);
		row.partial = Some(partial);
		self.put(pane, Some(row));
		Ok(())
	}

	fn last_below(&mut self, from: u64, below: u64) -> Result<Option<u64>, ValueError> {
		if below <= from {
			return Ok(None);
		}
		let staged =
			self.overlay.range(from..below).rev().find(|(_, row)| row.is_some()).map(|(pane, _)| *pane);
		let mut bound = below;
		let stored = loop {
			if bound <= from {
				break None;
			}
			match self.store.state_last(pane_range(self.group, Included(from), Excluded(bound)))? {
				None => break None,
				Some((key, _)) => {
					let pane = pane_of(&key)?;
					if matches!(self.overlay.get(&pane), Some(None)) {
						bound = pane;
					} else {
						break Some(pane);
					}
				}
			}
		};
		Ok(staged.max(stored))
	}
}

pub struct PaneEngine<G, C: Coord, A> {
	fold: PaneFold,
	merge: Merge<CountedAccumulator<A>>,
	unmerge: Option<fn(&mut CountedAccumulator<A>, &CountedAccumulator<A>)>,
	spans: PaneSpans<C::Span>,
	age_out: DueIndex<RollingAgeOut>,
	_pd: PhantomData<G>,
}

fn unmerge_of<A: UnmergeAccumulator>(running: &mut A, other: &A) {
	running.unmerge(other);
}

impl<G, C, A> PaneEngine<G, C, A>
where
	G: Clone + Ord + Hash + Debug + StateCodec,
	C: Coord,
	A: UnmergeAccumulator,
	RollingPane<CountedAccumulator<A>>: OperatorState,
	RollingIndexEntry<G>: OperatorState,
{
	pub fn running(spans: PaneSpans<C::Span>) -> Self {
		let mut engine = Self::queue(spans, Merge::of());
		engine.fold = PaneFold::Running;
		engine.unmerge = Some(unmerge_of::<CountedAccumulator<A>>);
		engine
	}
}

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
			age_out: DueIndex::default(),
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

	fn group_cutoff(&self, newest: u64, cutoff: Option<u64>) -> Option<u64> {
		let own = C::from_order(newest)
			.checked_sub_span(self.spans.lag)
			.and_then(|end| end.checked_sub_span(self.spans.size))
			.map(Coord::to_order);
		match (cutoff, own) {
			(Some(clock), Some(own)) => Some(clock.max(own)),
			(clock, own) => clock.or(own),
		}
	}

	pub fn earliest_age_out(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		self.age_out.earliest(store)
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
		let due: Vec<(GroupStateKey, RollingIndexEntry<G>)> =
			self.age_out.due(store, cutoff.to_order(), usize::MAX)?;
		let mut applied = PaneApplied::default();
		for (index_key, entry) in due {
			due_drop(store, &index_key)?;
			let Some(row) = get_classified::<
				_,
				RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>,
			>(store, from_ref(&RollingMetaKey(entry.group_id)))?
			.remove(0) else {
				return internal_err!("a rolling age out row names a group with no group row");
			};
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
				&mut applied,
			)?;
		}
		if !applied.withdrawn.is_empty() {
			store.remove_row_number_for_group(&applied.withdrawn)?;
		}
		self.age_out.settle(store)?;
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
				let lines = row.as_ref().map(|row| self.lines(C::from_order(row.newest)));
				let admission = match &row {
					Some(row) => self.group_cutoff(row.newest, cutoff),
					None => cutoff,
				};
				(group_id, (lines, admission))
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

	fn apply_group<P>(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		group_id: GroupId,
		events: PaneEvents<C, Contribution<A>>,
		cutoff: Option<u64>,
		new_accumulator: &dyn Fn() -> A,
		publisher: &P,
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
		let lines = stored.as_ref().map(|row| self.lines(C::from_order(row.newest)));
		let admission = match &stored {
			Some(row) => self.group_cutoff(row.newest, cutoff),
			None => cutoff,
		};
		let mut held = stored.as_mut().map(|row| take(&mut row.held)).unwrap_or_default();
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
			if let Some(mut row) = stored.filter(|_| held_changed) {
				row.held = held;
				set(store, vec![(RollingMetaKey(group_id), row)])?;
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
			applied,
		)
	}

	#[allow(clippy::too_many_arguments)]
	fn settle<P>(
		&mut self,
		mut view: Panes<'_, CountedAccumulator<A>>,
		group: &G,
		group_id: GroupId,
		mut row: RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>,
		existed: bool,
		prior_oldest: Option<u64>,
		cutoff: Option<u64>,
		publisher: &P,
		applied: &mut PaneApplied<P::Emit>,
	) -> Result<(), ValueError>
	where
		P: PanePublisher<G, C, A>,
		RollingGroup<CountedAccumulator<A>, P::Published, Contribution<A>>: OperatorState + HeapSize,
	{
		let lines = self.lines(C::from_order(row.newest));
		let admission = self.group_cutoff(row.newest, cutoff);
		row.held.retain(|_, record| {
			PaneLines::admits(Some(&lines), admission, record.seen, true)
				|| record
					.held
					.as_ref()
					.is_some_and(|(at, _)| PaneLines::admits(Some(&lines), admission, *at, true))
		});
		if let Some(cutoff) = admission {
			for (pane, value) in view.scan(Unbounded, Included(cutoff))? {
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
			PaneFold::Queue => lines.queue,
		};
		if let Some(through) = through
			&& row.crossed.is_none_or(|crossed| through > crossed)
		{
			let start = row.crossed.map_or(Unbounded, Excluded);
			for (pane, value) in view.scan(start, Included(through))? {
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
						let start = row.crossed.map_or(Unbounded, Excluded);
						for (_, open) in view.scan(start, Included(output))? {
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
						due_drop(store, &rolling_age_out_key(old, hash))?;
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
				due_drop(store, &rolling_age_out_key(old, hash))?;
			}
			self.age_out.set(
				store,
				vec![(
					rolling_age_out_key(oldest, hash),
					RollingIndexEntry {
						group: group.clone(),
						group_id,
					},
				)],
			)?;
		}
		set(store, vec![(RollingMetaKey(group_id), row)])
	}
}

#[cfg(test)]
mod tests;
