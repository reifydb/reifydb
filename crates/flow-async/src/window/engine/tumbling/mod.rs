// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::state::{StateCodec, decode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	key::operator::{
		keyspace::due::TumblingSeal,
		state::{GroupStateKey, KeyspaceId, group::GroupId},
	},
	metrics::heap::HeapSize,
	state::timer::StateStore,
};
use reifydb_macro::operator_state;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	operator::state::{
		due::{DueIndex, tumbling_seal_key},
		forget_pass::Forgetter,
	},
	window::{
		accumulator::{AccumulatorEvents, CountedAccumulator, WindowAccumulator},
		engine::{
			KeyspaceFamily, SealOrder, WindowReindex, WindowResult, config::WindowEngineConfig, group_hash,
			note_when_due_capped,
		},
		span::{WindowAnchor, WindowSpan},
	},
};

const OPENED_PER_ROW: usize = 512;

mod events;

pub type TumblingBuckets<G, S, X> = BTreeMap<(G, WindowSpan<S>), AccumulatorEvents<X>>;

#[derive(Clone)]
pub(crate) struct ResolvedSlot {
	group: GroupId,
	key: EncodedKey,
}

type SlotResolved<G, S> = HashMap<(G, WindowSpan<S>), ResolvedSlot>;

struct PendingEmit<G, S, Output> {
	group_id: GroupId,
	group: G,
	span: WindowSpan<S>,
	value: Output,
	prior: Option<Output>,
	withdraw: bool,
}

#[operator_state]
#[derive(Debug, Clone)]
pub struct WindowSlot<A> {
	pub row: Option<RowNumber>,
	pub first_time: DateTime,
	pub acc: CountedAccumulator<A>,
}

impl<A: HeapSize> HeapSize for WindowSlot<A> {
	fn heap_size(&self) -> usize {
		self.acc.heap_size()
	}
}

#[operator_state]
#[derive(Clone)]
pub struct TumblingIndexEntry {
	pub(crate) groups: Vec<GroupId>,
}

pub(crate) fn opened_index_rows(opened: &[(u64, GroupId)]) -> Vec<(GroupStateKey, TumblingIndexEntry)> {
	let mut by_start: BTreeMap<u64, Vec<GroupId>> = BTreeMap::new();
	for (start, id) in opened {
		by_start.entry(*start).or_default().push(*id);
	}
	let mut sets = Vec::new();
	for (start, ids) in by_start {
		for groups in ids.chunks(OPENED_PER_ROW) {
			sets.push((
				tumbling_seal_key(start, groups[0].partition(), start),
				TumblingIndexEntry {
					groups: groups.to_vec(),
				},
			));
		}
	}
	sets
}

impl<G, S, Accumulator> Forgetter for TumblingEngine<G, S, Accumulator>
where
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
{
	fn forget(
		&mut self,
		store: &mut dyn StateStore,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError> {
		let window_keyspace = self.family.keyspace(KeyspaceId::ACCUMULATOR, KeyspaceId::GUEST_ACCUMULATOR);
		let mut kept: Vec<(GroupId, RowNumber)> = Vec::new();
		for (key, row) in rows {
			if key.keyspace() != Some(window_keyspace) {
				continue;
			}
			let window: WindowSlot<Accumulator> = decode(row)?;
			if let (Some(group), Some(number)) = (key.group(), window.row) {
				kept.push((group, number));
			}
		}
		if !kept.is_empty() {
			store.set_row_numbers_for_groups(&kept)?;
		}
		let keys: Vec<GroupStateKey> = rows.iter().map(|(key, _)| key.clone()).collect();
		store.state_remove(&keys)
	}
}

pub struct TumblingEngine<G, S, Accumulator> {
	family: KeyspaceFamily,
	due_batch: usize,
	dropped_retractions: u64,
	opened: Vec<(G, WindowSpan<S>)>,
	seal: DueIndex<TumblingSeal>,
	earliest: Option<Option<u64>>,
	_pd: PhantomData<(G, S, Accumulator)>,
}

impl<G, S, Accumulator> SealOrder for TumblingEngine<G, S, Accumulator>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	G: StateCodec,
{
	fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		TumblingEngine::earliest_seal(self, store)
	}
}

impl<G, S, Accumulator> TumblingEngine<G, S, Accumulator>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	G: StateCodec,
{
	pub fn new(config: WindowEngineConfig) -> Self {
		Self {
			family: config.family(),
			due_batch: config.due_batch(),
			dropped_retractions: 0,
			opened: Vec::new(),
			seal: DueIndex::default(),
			earliest: None,
			_pd: PhantomData,
		}
	}

	pub fn dropped_retractions(&self) -> u64 {
		self.dropped_retractions
	}

	pub fn opened(&self) -> &[(G, WindowSpan<S>)] {
		&self.opened
	}

	pub fn reindex_windows(
		&mut self,
		store: &mut dyn StateStore,
		entries: &[WindowReindex<'_, G, S>],
	) -> Result<(), ValueError> {
		let mut drops = Vec::new();
		let mut sets = Vec::new();
		for entry in entries.iter().filter(|entry| entry.prior != entry.new) {
			let owner = group_hash(entry.group)?;
			let order = entry.window_start.order_key().to_order();
			if let Some(old) = entry.prior {
				drops.push(tumbling_seal_key(old, owner, order));
				if self.earliest.is_some_and(|known| known.is_none_or(|earliest| old <= earliest)) {
					self.earliest = None;
				}
			}
			if let Some(new) = entry.new {
				sets.push((
					tumbling_seal_key(new, owner, order),
					TumblingIndexEntry {
						groups: vec![entry.id],
					},
				));
				self.earliest = self
					.earliest
					.map(|known| Some(known.map_or(new, |earliest| earliest.min(new))));
			}
		}
		if !drops.is_empty() {
			store.state_remove(&drops)?;
		}
		if !sets.is_empty() {
			self.seal.set(store, sets)?;
		}
		Ok(())
	}

	pub fn index_opened(
		&mut self,
		store: &mut dyn StateStore,
		opened: &[(u64, GroupId)],
	) -> Result<(), ValueError> {
		let Some(first) = opened.iter().map(|(start, _)| *start).min() else {
			return Ok(());
		};
		self.earliest = self.earliest.map(|known| Some(known.map_or(first, |earliest| earliest.min(first))));
		self.seal.set(store, opened_index_rows(opened))
	}

	pub fn apply<K, NA>(
		&mut self,
		store: &mut dyn StateStore,
		buckets: TumblingBuckets<G, S, Accumulator::Contributions>,
		order: &[(G, WindowSpan<S>)],
		slot_key: K,
		new_accumulator: NA,
	) -> Result<Vec<WindowResult<G, S, Accumulator::Output>>, ValueError>
	where
		K: Fn(&G, S) -> (GroupId, EncodedKey),
		NA: Fn() -> Accumulator,
	{
		self.dropped_retractions = 0;
		self.opened.clear();
		if buckets.is_empty() {
			return Ok(Vec::new());
		}
		let slot_resolved = Self::resolve_slots(order, &slot_key);
		reifydb_assertions! {
			let ordered = slot_resolved.len();
			let bucketed = buckets.len();
			assert!(
				ordered == bucketed,
				"the resolution order must name every bucket exactly once; a bucket missing from it \
				 gets no row number and would be dropped from this batch, while a duplicate silently \
				 renumbers a window that already published under another row \
				 (order={ordered}, buckets={bucketed})"
			);
		}
		self.apply_events(store, buckets, order, &slot_resolved, &new_accumulator)
	}

	pub fn seal_due_within(
		&mut self,
		store: &mut dyn StateStore,
		threshold: u64,
		budget: usize,
	) -> Result<Vec<GroupId>, ValueError> {
		let due: Vec<(GroupStateKey, TumblingIndexEntry)> = self.seal.due(store, threshold, budget)?;

		let mut out: Vec<GroupId> = Vec::with_capacity(due.len());
		let mut index_keys: Vec<GroupStateKey> = Vec::with_capacity(due.len());
		for (index_key, entry) in due {
			index_keys.push(index_key);
			out.extend(entry.groups);
		}
		if !index_keys.is_empty() {
			store.state_remove(&index_keys)?;
		}
		self.seal.settle(store)?;
		if !out.is_empty() {
			self.earliest = None;
		}
		reifydb_assertions! {
			let sealed: std::collections::HashSet<GroupId> = out.iter().copied().collect();
			for entry in crate::operator::state::due::due_all::<TumblingSeal, TumblingIndexEntry>(store)? {
				assert!(
					!entry.groups.iter().any(|group| sealed.contains(group)),
					"the due index still holds a row for a group that is about to be queued for \
					 forgetting; a window group must own exactly one index row, or forgetting it orphans \
					 the rows left behind under a group id nothing resolves again"
				);
			}
		}
		note_when_due_capped(index_keys.len(), self.due_batch);
		Ok(out)
	}

	pub fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		if let Some(known) = self.earliest {
			reifydb_assertions! {
				let grounded = crate::operator::state::due::due_earliest::<TumblingSeal>(store)?;
				assert!(
					known == grounded,
					"the earliest seal held in memory is {known:?} but the index holds {grounded:?}; \
					 one above the index seals its earliest window late, one below seals early"
				);
			}
			return Ok(known);
		}
		let earliest = self.seal.earliest(store)?;
		self.earliest = Some(earliest);
		Ok(earliest)
	}
}

#[cfg(test)]
mod tests;
