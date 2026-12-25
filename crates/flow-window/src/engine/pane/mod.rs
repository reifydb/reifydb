// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_macro::operator_state;
use reifydb_model::{key::operator::state::group::GroupId, metrics::heap::HeapSize, state::timer::StateStore};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::{
	accumulator::{Contribution, CountedAccumulator, UnmergeAccumulator, WindowAccumulator},
	engine::{
		EmitKind,
		daba::{DabaQueue, Merge},
	},
	meta::RollingPublished,
	state::seal::coord::Coord,
};

mod apply;
mod engine;
mod held;
mod panes;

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

impl<A, P, X> RollingGroup<A, P, X> {
	fn holding(held: BTreeMap<u64, RollingHeld<X>>) -> Self {
		Self {
			newest: 0,
			oldest: 0,
			crossed: None,
			running: None,
			queue: DabaQueue::default(),
			published: None,
			held,
		}
	}

	fn held_through(&self) -> Option<u64> {
		let last = |record: &RollingHeld<X>| match &record.held {
			Some((at, _)) => record.seen.max(*at),
			None => record.seen,
		};
		self.held.values().map(last).max()
	}

	fn is_parked(&self) -> bool {
		self.oldest > self.newest
	}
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

pub(crate) struct ChangeStart<X> {
	newest: Option<u64>,
	held: BTreeMap<u64, RollingHeld<X>>,
}

pub struct PaneEngine<G, C: Coord, A: WindowAccumulator> {
	fold: PaneFold,
	merge: Merge<CountedAccumulator<A>>,
	unmerge: Option<fn(&mut CountedAccumulator<A>, &CountedAccumulator<A>)>,
	spans: PaneSpans<C::Span>,
	starts: HashMap<GroupId, ChangeStart<Contribution<A>>>,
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

#[cfg(test)]
mod tests;
