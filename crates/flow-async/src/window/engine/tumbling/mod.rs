// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::state::{OperatorState, StateCodec, decode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	internal_err,
	key::operator::{
		keyspace::due::TumblingSeal,
		state::{GroupId, GroupStateKey, KeyspaceId},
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
	operator::{
		state::{
			due::{DueIndex, tumbling_seal_key},
			forget_pass::Forgetter,
		},
		state_access::batch,
	},
	window::{
		accumulator::{AccumulatorEvents, CountedAccumulator, WindowAccumulator},
		engine::{
			EmitKind, KeyspaceFamily, SealOrder, WindowReindex, WindowResult, WindowStateKey,
			config::WindowEngineConfig, group_hash, note_when_due_capped,
		},
		span::{WindowAnchor, WindowSpan},
	},
};

pub type TumblingBuckets<G, S, X> = BTreeMap<(G, WindowSpan<S>), AccumulatorEvents<X>>;

#[derive(Clone)]
struct ResolvedSlot {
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

pub struct DueWindow<G, S> {
	pub group: G,
	pub group_id: GroupId,
	pub window_start: S,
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
pub struct TumblingIndexEntry<G, S> {
	pub(crate) group: G,
	pub(crate) window_start: S,
	pub(crate) group_id: GroupId,
	pub(crate) slot_key: Vec<u8>,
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
	TumblingIndexEntry<G, S>: OperatorState,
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
	TumblingIndexEntry<G, S>: OperatorState,
{
	pub fn new(config: WindowEngineConfig) -> Self {
		Self {
			family: config.family(),
			due_batch: config.due_batch(),
			dropped_retractions: 0,
			seal: DueIndex::default(),
			earliest: None,
			_pd: PhantomData,
		}
	}

	pub fn dropped_retractions(&self) -> u64 {
		self.dropped_retractions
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
						group: entry.group.clone(),
						window_start: entry.window_start,
						group_id: entry.id,
						slot_key: entry.slot_key.as_bytes().to_vec(),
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

	fn resolve_slots<K>(order: &[(G, WindowSpan<S>)], slot_key: &K) -> SlotResolved<G, S>
	where
		K: Fn(&G, S) -> (GroupId, EncodedKey),
	{
		let mut resolved: SlotResolved<G, S> = HashMap::with_capacity(order.len());
		for (group, span) in order {
			let (id, key) = slot_key(group, span.start);
			resolved.insert(
				(group.clone(), *span),
				ResolvedSlot {
					group: id,
					key,
				},
			);
		}
		resolved
	}

	fn apply_events<NA>(
		&mut self,
		store: &mut dyn StateStore,
		mut buckets: TumblingBuckets<G, S, Accumulator::Contributions>,
		order: &[(G, WindowSpan<S>)],
		slot_resolved: &SlotResolved<G, S>,
		new_accumulator: &NA,
	) -> Result<Vec<WindowResult<G, S, Accumulator::Output>>, ValueError>
	where
		NA: Fn() -> Accumulator,
	{
		let mut pending: Vec<PendingEmit<G, S, Accumulator::Output>> = Vec::new();

		let mut keys: Vec<WindowStateKey> = Vec::new();
		let mut slots: HashMap<(G, WindowSpan<S>), usize> = HashMap::new();
		let mut claimed: HashSet<WindowStateKey> = HashSet::new();
		for ordered in order {
			if !buckets.contains_key(ordered) {
				continue;
			}
			let Some(resolved) = slot_resolved.get(ordered) else {
				continue;
			};
			let state_key = WindowStateKey::new(self.family, resolved.group, resolved.key.clone());
			if !claimed.insert(state_key.clone()) {
				return internal_err!(
					"two windows of one batch resolve to one accumulator slot (group={:?})",
					resolved.group
				);
			}
			slots.insert(ordered.clone(), keys.len());
			keys.push(state_key);
		}
		let batch_time = store.batch_time();
		let mut session = match keys.is_empty() {
			true => None,
			false => Some(batch::<_, WindowSlot<Accumulator>>(store, &keys)?),
		};
		let mut held: Vec<(usize, WindowSlot<Accumulator>)> = Vec::new();

		for ordered in order {
			let Some(events) = buckets.remove(ordered) else {
				continue;
			};
			let (group, span) = ordered.clone();

			let Some(ResolvedSlot {
				group: id,
				..
			}) = slot_resolved.get(&(group.clone(), span)).cloned()
			else {
				continue;
			};
			let (Some(session), Some(&slot)) = (session.as_mut(), slots.get(&(group.clone(), span))) else {
				continue;
			};

			let mut window = match session.value(slot)? {
				Some(window) => window,
				None => WindowSlot {
					row: None,
					first_time: span.start.as_time().unwrap_or(batch_time),
					acc: CountedAccumulator::new(new_accumulator()),
				},
			};
			let was_empty_before = window.acc.is_empty();
			let prior = if was_empty_before {
				None
			} else {
				window.acc.finalize()
			};

			self.dropped_retractions += window.acc.apply(&events).dropped;

			let value = window.acc.finalize();

			match value {
				Some(value) => {
					pending.push(PendingEmit {
						group_id: id,
						group,
						span,
						value,
						prior,
						withdraw: false,
					});
					held.push((slot, window));
				}
				None => match prior.clone() {
					Some(p) => {
						pending.push(PendingEmit {
							group_id: id,
							group,
							span,
							value: p,
							prior,
							withdraw: true,
						});
						held.push((slot, window));
					}
					None => {
						session.set(slot, &window)?;
					}
				},
			}
		}
		reifydb_assertions! {
			assert!(
				buckets.is_empty(),
				"the resolution order must drain every bucket; a leftover bucket's events were \
				 silently dropped and its window never gets a row number (leftovers={})",
				buckets.len()
			);
		}

		let unnumbered: Vec<usize> = pending
			.iter()
			.zip(&held)
			.enumerate()
			.filter(|(_, (emit, (_, window)))| !emit.withdraw && window.row.is_none())
			.map(|(index, _)| index)
			.collect();
		let mut assigned: HashMap<usize, (RowNumber, bool)> = HashMap::with_capacity(unnumbered.len());
		if !unnumbered.is_empty() {
			let groups: Vec<GroupId> = unnumbered.iter().map(|&index| pending[index].group_id).collect();
			let surviving = store.get_row_numbers_for_groups(&groups)?;
			reifydb_assertions! {
				let requested = groups.len();
				let returned = surviving.len();
				assert!(
					returned == requested,
					"the identity lookup must answer every unnumbered window; a short answer leaves a \
					 publishing window without a row (requested={requested}, returned={returned})"
				);
			}
			let fresh = surviving.iter().filter(|row| row.is_none()).count();
			let mut next = match fresh {
				0 => 0,
				count => store.mint_row_numbers(count)?.0,
			};
			for (&index, row) in unnumbered.iter().zip(surviving) {
				let numbered = match row {
					Some(row) => (row, false),
					None => {
						let row = RowNumber(next);
						next += 1;
						(row, true)
					}
				};
				assigned.insert(index, numbered);
			}
		}

		let mut results: Vec<WindowResult<G, S, Accumulator::Output>> = Vec::with_capacity(pending.len());
		let mut withdrawn: Vec<GroupId> = Vec::new();
		for (index, (emit, (slot, mut window))) in pending.into_iter().zip(held).enumerate() {
			let (row_number, kind) = if emit.withdraw {
				let Some(row_number) = window.row else {
					return internal_err!(
						"a window holding a prior output must already own its row; withdrawing \
						 without one names a row no sink can find (group={:?})",
						emit.group_id
					);
				};
				withdrawn.push(emit.group_id);
				window.row = None;
				(row_number, EmitKind::Remove)
			} else {
				match (window.row, assigned.remove(&index)) {
					(Some(row_number), _) => (row_number, EmitKind::Update),
					(None, Some((row_number, true))) => (row_number, EmitKind::Insert),
					(None, Some((row_number, false))) => (row_number, EmitKind::Update),
					(None, None) => {
						return internal_err!(
							"a publishing window was left without a row (group={:?})",
							emit.group_id
						);
					}
				}
			};
			if !emit.withdraw {
				if window.row.is_none() {
					window.first_time = emit.span.start.as_time().unwrap_or(batch_time);
				}
				window.row = Some(row_number);
			}
			let first_time = window.first_time;
			if let Some(session) = session.as_mut() {
				session.set(slot, &window)?;
			}
			results.push(WindowResult {
				row_number,
				group: emit.group,
				span: emit.span,
				value: emit.value,
				prior: emit.prior,
				kind,
				first_time: Some(first_time),
			});
		}
		if let Some(session) = session {
			session.commit(store)?;
		}
		if !withdrawn.is_empty() {
			store.remove_row_number_for_group(&withdrawn)?;
		}
		Ok(results)
	}

	pub fn seal_due_within(
		&mut self,
		store: &mut dyn StateStore,
		threshold: u64,
		budget: usize,
	) -> Result<Vec<DueWindow<G, S>>, ValueError> {
		let due: Vec<(GroupStateKey, TumblingIndexEntry<G, S>)> = self.seal.due(store, threshold, budget)?;

		let mut out: Vec<DueWindow<G, S>> = Vec::with_capacity(due.len());
		let mut index_keys: Vec<GroupStateKey> = Vec::with_capacity(due.len());
		for (index_key, entry) in due {
			index_keys.push(index_key);
			out.push(DueWindow {
				group: entry.group,
				group_id: entry.group_id,
				window_start: entry.window_start,
			});
		}
		if !index_keys.is_empty() {
			store.state_remove(&index_keys)?;
		}
		self.seal.settle(store)?;
		if !out.is_empty() {
			self.earliest = None;
		}
		reifydb_assertions! {
			for entry in crate::operator::state::due::due_all::<TumblingSeal, TumblingIndexEntry<G, S>>(store)? {
				assert!(
					!out.iter().any(|window| window.group_id == entry.group_id),
					"the due index still holds a row for a group that is about to be queued for \
					 forgetting; a window group must own exactly one index row, or forgetting it orphans \
					 the rows left behind under a group id nothing resolves again"
				);
			}
		}
		note_when_due_capped(out.len(), self.due_batch);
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
