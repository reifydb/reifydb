// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::state::{OperatorState, StateCodec, decode, decode_body, encode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	internal_err,
	key::operator::{
		keyspace::due::{TumblingSeal, TumblingSealSuffix},
		state::{GroupId, GroupStateKey, IntoGroupStateKey, OperatorStateKey},
	},
	metrics::heap::HeapSize,
	state::{timer::StateStore, typed::SuffixBytes},
};
use reifydb_macro::operator_state;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	operator::{
		state::{
			due::{DueIndex, tumbling_seal_key},
			forget_pass::enqueue_forgotten,
			seal::rule::is_sealed,
		},
		state_access::{batch, set},
	},
	window::{
		accumulator::{CountedAccumulator, WindowAccumulator},
		engine::{
			EmitKind, KeyspaceFamily, MetaFate, MetaHighWater, MetaKey, MetaSweep, SealOrder, WindowResult,
			WindowStateKey, config::TumblingCarryConfig, group_hash, meta_key_for,
			tumbling::TumblingBuckets,
		},
		span::{SlotSpan, WindowAnchor, WindowSpan},
	},
};

#[operator_state]
#[derive(Debug, Clone)]
pub struct WindowEntry<S, Carry, Output> {
	row: Option<RowNumber>,
	span: WindowSpan<S>,
	carry_out: Option<Carry>,
	last_output: Option<Output>,
	first_time: DateTime,
}

impl<S: HeapSize, Carry: HeapSize, Output: HeapSize> HeapSize for WindowEntry<S, Carry, Output> {
	fn heap_size(&self) -> usize {
		self.span.heap_size() + self.carry_out.heap_size() + self.last_output.heap_size()
	}
}

#[operator_state]
#[derive(Debug, Clone)]
pub struct CarryMeta<S, Carry, Output> {
	group: Option<Vec<u8>>,
	high_water: Option<S>,
	immutable_up_to: Option<S>,
	immutable_carry: Option<Carry>,
	windows: BTreeMap<S, WindowEntry<S, Carry, Output>>,
}

impl<S: HeapSize, Carry: HeapSize, Output: HeapSize> HeapSize for CarryMeta<S, Carry, Output> {
	fn heap_size(&self) -> usize {
		self.group.heap_size()
			+ self.high_water.heap_size()
			+ self.immutable_up_to.heap_size()
			+ self.immutable_carry.heap_size()
			+ self.windows.heap_size()
	}
}

impl<S, Carry, Output> Default for CarryMeta<S, Carry, Output> {
	fn default() -> Self {
		Self {
			group: None,
			high_water: None,
			immutable_up_to: None,
			immutable_carry: None,
			windows: BTreeMap::new(),
		}
	}
}

impl<S: WindowAnchor, Carry, Output> MetaHighWater for CarryMeta<S, Carry, Output>
where
	Self: OperatorState,
{
	fn high_water_order(&self) -> Option<u64> {
		self.high_water.map(|hw| hw.order_key().to_order())
	}
}

#[operator_state]
#[derive(Debug, Clone, Default)]
struct CarryDue {}

fn carry_due_key<S: WindowAnchor>(owner: Hash128, oldest: S) -> GroupStateKey {
	let order = oldest.to_order();
	tumbling_seal_key(order, owner, order)
}

fn carry_due_owner(key: &GroupStateKey) -> Result<Hash128, ValueError> {
	let Some((_, _, suffix)) = OperatorStateKey::decode_inner(key.as_bytes()) else {
		return internal_err!("a carry due key must decode");
	};
	let Some(due) = TumblingSealSuffix::from_suffix_bytes(suffix) else {
		return internal_err!("a carry due key must carry its owner");
	};
	Ok(due.owner.0)
}

fn move_carry_due<S: WindowAnchor>(
	store: &mut dyn StateStore,
	seal: &mut DueIndex<TumblingSeal>,
	earliest: &mut Option<Option<u64>>,
	moves: Vec<(Hash128, Option<S>, Option<S>)>,
) -> Result<(), ValueError> {
	let mut drops: Vec<GroupStateKey> = Vec::new();
	let mut sets: Vec<(GroupStateKey, CarryDue)> = Vec::new();
	for (owner, before, after) in moves {
		if before == after {
			continue;
		}
		if let Some(before) = before {
			drops.push(carry_due_key(owner, before));
			let old = before.to_order();
			if earliest.is_some_and(|known| known.is_none_or(|known| old <= known)) {
				*earliest = None;
			}
		}
		if let Some(after) = after {
			sets.push((carry_due_key(owner, after), CarryDue::default()));
			let new = after.to_order();
			*earliest = earliest.map(|known| Some(known.map_or(new, |known| known.min(new))));
		}
	}
	if !drops.is_empty() {
		store.state_remove(&drops)?;
	}
	if !sets.is_empty() {
		seal.set(store, sets)?;
	}
	Ok(())
}

type MetaLoaded<G, S, Carry, Output> = HashMap<G, CarryMeta<S, Carry, Output>>;
type SlotResolved = Vec<Option<(GroupId, EncodedKey)>>;

struct PendingCarry<S, Output> {
	group_id: GroupId,
	span: WindowSpan<S>,
	value: Output,
	prior: Option<Output>,
	withdraw: bool,
	first_time: DateTime,
	row: Option<RowNumber>,
}

pub struct TumblingCarryEngine<G, S: WindowAnchor, Accumulator, Carry, Output> {
	family: KeyspaceFamily,
	meta_sweep: MetaSweep,
	seal: DueIndex<TumblingSeal>,
	earliest: Option<Option<u64>>,
	due_batch: usize,
	immutable: Option<SlotSpan<S>>,
	idle_forget: Option<SlotSpan<S>>,
	_pd: PhantomData<(G, Accumulator, Carry, Output)>,
}

impl<G, S, Accumulator, Carry, Output> SealOrder for TumblingCarryEngine<G, S, Accumulator, Carry, Output>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	Carry: Clone + Debug,
	Output: Clone + Debug,
	G: StateCodec,
	S: HeapSize,
	Carry: HeapSize,
	Output: HeapSize,
	CarryMeta<S, Carry, Output>: OperatorState,
{
	fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		TumblingCarryEngine::earliest_seal(self, store)
	}
}

impl<G, S, Accumulator, Carry, Output> TumblingCarryEngine<G, S, Accumulator, Carry, Output>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	Carry: Clone + Debug,
	Output: Clone + Debug,
	G: StateCodec,
	S: HeapSize,
	Carry: HeapSize,
	Output: HeapSize,
	CarryMeta<S, Carry, Output>: OperatorState,
{
	pub fn new(config: TumblingCarryConfig<S>) -> Self {
		Self {
			family: config.base().family(),
			meta_sweep: MetaSweep::default(),
			seal: DueIndex::default(),
			earliest: None,
			due_batch: config.base().due_batch(),
			immutable: config.immutable(),
			idle_forget: config.idle_forget(),
			_pd: PhantomData,
		}
	}

	pub fn seal_due<K>(
		&mut self,
		store: &mut dyn StateStore,
		first_admitted: S,
		row_key: K,
	) -> Result<usize, ValueError>
	where
		K: Fn(&G, S) -> EncodedKey,
	{
		let family = self.family;
		let idle_forget = self.idle_forget;
		let threshold = first_admitted.to_order();
		let mut doomed: Vec<GroupStateKey> = Vec::new();
		let mut groups: Vec<GroupId> = Vec::new();
		if let Some(below) = threshold.checked_sub(1) {
			let due: Vec<(GroupStateKey, CarryDue)> = self.seal.due(store, below, self.due_batch)?;
			let mut owners: Vec<Hash128> = Vec::with_capacity(due.len());
			for (key, _) in &due {
				owners.push(carry_due_owner(key)?);
			}
			let meta_keys: Vec<MetaKey> = owners.iter().map(|owner| meta_key_for(*owner)).collect();
			let mut metas = batch::<_, CarryMeta<S, Carry, Output>>(store, &meta_keys)?;
			let mut moves: Vec<(Hash128, Option<S>, Option<S>)> = Vec::with_capacity(owners.len());
			for (slot, owner) in owners.iter().enumerate() {
				let Some(mut meta) = metas.value(slot)? else {
					return internal_err!(
						"a carry due row names a group with no meta; its windows can never seal"
					);
				};
				let before = meta.windows.keys().next().copied();
				let sealed: Vec<S> = meta
					.windows
					.keys()
					.copied()
					.take_while(|first| is_sealed(*first, first_admitted))
					.collect();
				if !sealed.is_empty() {
					let recorded = meta
						.group
						.clone()
						.expect("a carry meta with live windows records its group");
					let group: G = decode_body(&EncodedPodRow::new(&recorded))?;
					Self::fold_windows(&mut meta, &sealed);
					for first in sealed {
						let slot_key = row_key(&group, first);
						let id = GroupId::of(&slot_key);
						doomed.push((&WindowStateKey::new(family, id, slot_key))
							.into_group_state_key());
						groups.push(id);
					}
					metas.set(slot, &meta)?;
				}
				moves.push((*owner, before, meta.windows.keys().next().copied()));
			}
			metas.commit(store)?;
			move_carry_due(store, &mut self.seal, &mut self.earliest, moves)?;
			self.seal.settle(store)?;
		}
		let mut dropped = 0;
		if idle_forget.is_some() {
			dropped = self.sweep_idle(store, first_admitted, &row_key, &mut doomed, &mut groups)?;
		}
		if store.state_forgets_groups() {
			enqueue_forgotten(store, &groups)?;
		} else {
			if !doomed.is_empty() {
				store.state_remove(&doomed)?;
			}
		}
		Ok(dropped)
	}

	pub fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		if let Some(known) = self.earliest {
			return Ok(known);
		}
		let earliest = self.seal.earliest(store)?;
		self.earliest = Some(earliest);
		Ok(earliest)
	}

	fn sweep_idle<K>(
		&mut self,
		store: &mut dyn StateStore,
		first_admitted: S,
		row_key: &K,
		doomed: &mut Vec<GroupStateKey>,
		groups: &mut Vec<GroupId>,
	) -> Result<usize, ValueError>
	where
		K: Fn(&G, S) -> EncodedKey,
	{
		let family = self.family;
		let idle_forget = self.idle_forget;
		let threshold = first_admitted.to_order();
		let seal = &mut self.seal;
		let earliest = &mut self.earliest;
		self.meta_sweep.sweep_with(store, threshold, |store, key, bytes| {
			let mut meta = decode::<CarryMeta<S, Carry, Output>>(bytes)?;
			let before = meta.windows.keys().next().copied();
			let sealed: Vec<S> = meta
				.windows
				.keys()
				.copied()
				.take_while(|first| is_sealed(*first, first_admitted))
				.collect();
			let folded = !sealed.is_empty();
			if folded {
				let recorded =
					meta.group.clone().expect("a carry meta with live windows records its group");
				let group: G = decode_body(&EncodedPodRow::new(&recorded))?;
				Self::fold_windows(&mut meta, &sealed);
				let after = meta.windows.keys().next().copied();
				move_carry_due(store, seal, earliest, vec![(group_hash(&group)?, before, after)])?;
				for first in sealed {
					let slot = row_key(&group, first);
					let id = GroupId::of(&slot);
					doomed.push((&WindowStateKey::new(family, id, slot)).into_group_state_key());
					groups.push(id);
				}
			}
			let Some(high_water) = meta.high_water else {
				return Ok(MetaFate::Ignored);
			};
			let hw = high_water.order_key().to_order();
			if hw < threshold {
				let revisit =
					idle_forget.map_or(u64::MAX, |forget| high_water.add_span(forget).to_order());
				if revisit < threshold {
					return Ok(MetaFate::Stale);
				}
				if folded {
					set(store, vec![(key, meta)])?;
				}
				return Ok(MetaFate::Survives(revisit));
			}
			let earliest = meta.windows.keys().next().map_or(hw, |first| first.to_order());
			if folded {
				set(store, vec![(key, meta)])?;
			}
			Ok(MetaFate::Survives(earliest))
		})
	}

	fn fold_windows(meta: &mut CarryMeta<S, Carry, Output>, sealed: &[S]) {
		for first in sealed {
			let carry_out = meta.windows.remove(first).expect("sealed window entry present").carry_out;
			meta.immutable_up_to = Some(*first);
			meta.immutable_carry = carry_out;
		}
	}

	#[allow(clippy::too_many_arguments)]
	pub fn apply<K, NA, BO, CF>(
		&mut self,
		store: &mut dyn StateStore,
		buckets: TumblingBuckets<G, S, Accumulator::Contributions>,
		order: &[(G, WindowSpan<S>)],
		row_key: K,
		new_accumulator: NA,
		build_output: BO,
		carry_forward: CF,
	) -> Result<Vec<WindowResult<G, S, Output>>, ValueError>
	where
		K: Fn(&G, S) -> EncodedKey,
		NA: Fn() -> Accumulator,
		BO: Fn(&G, WindowSpan<S>, &Accumulator::Output, Option<&Carry>) -> Option<Output>,
		CF: Fn(&Accumulator::Output, Option<&Carry>) -> Option<Carry>,
	{
		if buckets.is_empty() {
			return Ok(Vec::new());
		}
		let immutable = self.immutable;
		let batch_time = store.batch_time();
		let mut groups: Vec<G> = buckets.keys().map(|(group, _)| group.clone()).collect();
		groups.dedup();
		let mut owners: Vec<Hash128> = Vec::with_capacity(groups.len());
		for group in &groups {
			owners.push(group_hash(group)?);
		}
		let meta_keys: Vec<MetaKey> = owners.iter().map(|owner| meta_key_for(*owner)).collect();
		let mut metas = batch::<_, CarryMeta<S, Carry, Output>>(store, &meta_keys)?;
		let mut meta_loaded: MetaLoaded<G, S, Carry, Output> = HashMap::with_capacity(groups.len());
		for (slot, group) in groups.iter().enumerate() {
			meta_loaded.insert(group.clone(), metas.value(slot)?.unwrap_or_default());
		}
		let oldest_before: Vec<Option<S>> = groups
			.iter()
			.map(|group| meta_loaded.get(group).and_then(|meta| meta.windows.keys().next().copied()))
			.collect();
		let slot_resolved = self.resolve_survivor_rows(&buckets, &meta_loaded, &row_key)?;
		let (keys, slot_of) = self.session_keys(&buckets, &slot_resolved, &meta_loaded, &row_key);
		let mut windows = batch::<_, CountedAccumulator<Accumulator>>(store, &keys)?;

		let mut earliest_affected: BTreeMap<G, S> = BTreeMap::new();
		let mut touched: HashMap<usize, CountedAccumulator<Accumulator>> = HashMap::new();
		for (((group, span), events), slot_pre) in buckets.into_iter().zip(slot_resolved) {
			let entry = meta_loaded.entry(group.clone()).or_default();
			if entry.group.is_none() {
				entry.group = Some(encode(&group)?.body().to_vec());
			}
			if matches!(entry.immutable_up_to, Some(s) if span.start <= s) {
				continue;
			}
			if slot_pre.is_none() {
				continue;
			}
			let slot = slot_of[&(group.clone(), span.start)];

			let mut accumulator =
				windows.value(slot)?.unwrap_or_else(|| CountedAccumulator::new(new_accumulator()));
			let changed = accumulator.apply(&events).touched;
			if !changed {
				continue;
			}
			windows.set(slot, &accumulator)?;
			touched.insert(slot, accumulator);

			entry.windows.entry(span.start).or_insert_with(|| WindowEntry {
				row: None,
				span,
				carry_out: None,
				last_output: None,
				first_time: span.start.as_time().unwrap_or(batch_time),
			});
			if entry.high_water.is_none_or(|hw| span.start > hw) {
				entry.high_water = Some(span.start);
			}

			let e = earliest_affected.entry(group).or_insert(span.start);
			if span.start < *e {
				*e = span.start;
			}
		}

		let mut pending: Vec<(G, PendingCarry<S, Output>)> = Vec::new();
		for (group, start) in earliest_affected {
			self.meta_sweep.lower_low_water(start.to_order());
			let meta = meta_loaded.get_mut(&group).expect("affected group has meta");

			let mut prev_carry: Option<Carry> = match meta.windows.range(..start).next_back() {
				Some((_, w)) => w.carry_out.clone(),
				None => meta.immutable_carry.clone(),
			};

			let starts: Vec<S> = meta.windows.range(start..).map(|(c, _)| *c).collect();
			let mut emptied: Vec<S> = Vec::new();
			for window in starts {
				let slot = *slot_of
					.get(&(group.clone(), window))
					.expect("an emitted window is in the session");
				let slot_group = keys[slot].group;
				let span = meta.windows.get(&window).expect("window entry present").span;
				let read;
				let accumulator: Option<&CountedAccumulator<Accumulator>> = match touched.get(&slot) {
					Some(accumulator) => Some(accumulator),
					None => {
						read = windows.value(slot)?;
						read.as_ref()
					}
				};
				let drained = accumulator.is_some_and(CountedAccumulator::is_empty);
				let finalized = accumulator.and_then(|a| a.finalize());
				let emitted = finalized.as_ref().and_then(|value| {
					build_output(&group, span, value, prev_carry.as_ref()).map(|out| (value, out))
				});
				match emitted {
					Some((value, out)) => {
						let new_carry = carry_forward(value, prev_carry.as_ref());
						let w = meta.windows.get_mut(&window).expect("window entry present");
						w.carry_out = new_carry.clone();
						let prior = w.last_output.replace(out.clone());
						let first_time = w.first_time;
						let row = w.row;
						if new_carry.is_some() {
							prev_carry = new_carry;
						}
						pending.push((
							group.clone(),
							PendingCarry {
								group_id: slot_group,
								span,
								value: out,
								prior,
								withdraw: false,
								first_time,
								row,
							},
						));
					}
					None => {
						if let Some((prev, first_time, row)) =
							meta.windows.get(&window).and_then(|w| {
								w.last_output
									.clone()
									.map(|prev| (prev, w.first_time, w.row))
							}) {
							pending.push((
								group.clone(),
								PendingCarry {
									group_id: slot_group,
									span,
									value: prev,
									prior: None,
									withdraw: true,
									first_time,
									row,
								},
							));
						}
						if drained {
							windows.remove(slot);
						}
						emptied.push(window);
					}
				}
			}

			for window in emptied {
				meta.windows.remove(&window);
			}

			if let (Some(immutable), Some(hw)) = (immutable, meta.high_water) {
				let to_fold: Vec<S> = meta
					.windows
					.keys()
					.copied()
					.take_while(|first| hw.span_since(*first) > immutable)
					.collect();
				Self::fold_windows(meta, &to_fold);
				for first in to_fold {
					let slot = *slot_of
						.get(&(group.clone(), first))
						.expect("a window the fold takes is in the session");
					windows.remove(slot);
				}
			}
		}

		let rank: HashMap<(G, S), usize> = order
			.iter()
			.enumerate()
			.map(|(index, (group, span))| ((group.clone(), span.start), index))
			.collect();
		pending.sort_by_key(|(group, emit)| {
			rank.get(&(group.clone(), emit.span.start)).copied().unwrap_or(usize::MAX)
		});

		let fresh = pending.iter().filter(|(_, emit)| !emit.withdraw && emit.row.is_none()).count();
		let mut next_fresh = match fresh {
			0 => 0,
			count => store.mint_row_numbers(count)?.0,
		};
		let mut results: Vec<WindowResult<G, S, Output>> = Vec::with_capacity(pending.len());
		for (group, emit) in pending {
			let (row_number, kind) = match (emit.withdraw, emit.row) {
				(true, Some(row_number)) => (row_number, EmitKind::Remove),
				(true, None) => {
					return internal_err!(
						"a carry window holding a prior output must already own its row; withdrawing \
						 it without one would leave its published row behind (group={:?})",
						emit.group_id
					);
				}
				(false, Some(row_number)) => (row_number, EmitKind::Update),
				(false, None) => {
					let row_number = RowNumber(next_fresh);
					next_fresh += 1;
					if let Some(entry) = meta_loaded
						.get_mut(&group)
						.and_then(|meta| meta.windows.get_mut(&emit.span.start))
					{
						entry.row = Some(row_number);
					}
					(row_number, EmitKind::Insert)
				}
			};
			results.push(WindowResult {
				row_number,
				group,
				span: emit.span,
				value: emit.value,
				prior: emit.prior,
				kind,
				first_time: Some(emit.first_time),
			});
		}

		windows.commit(store)?;
		let mut moves: Vec<(Hash128, Option<S>, Option<S>)> = Vec::with_capacity(groups.len());
		for (slot, group) in groups.iter().enumerate() {
			let meta = meta_loaded.get(group).expect("every bucket group has meta");
			metas.set(slot, meta)?;
			moves.push((owners[slot], oldest_before[slot], meta.windows.keys().next().copied()));
		}
		metas.commit(store)?;
		move_carry_due(store, &mut self.seal, &mut self.earliest, moves)?;
		Ok(results)
	}

	fn session_keys<K>(
		&self,
		buckets: &TumblingBuckets<G, S, Accumulator::Contributions>,
		slot_resolved: &SlotResolved,
		meta_loaded: &MetaLoaded<G, S, Carry, Output>,
		row_key: &K,
	) -> (Vec<WindowStateKey>, HashMap<(G, S), usize>)
	where
		K: Fn(&G, S) -> EncodedKey,
	{
		let mut keys: Vec<WindowStateKey> = Vec::new();
		let mut slot_of: HashMap<(G, S), usize> = HashMap::new();
		let mut bucket_starts: BTreeMap<G, BTreeSet<S>> = BTreeMap::new();
		for ((group, span), slot_pre) in buckets.keys().zip(slot_resolved) {
			let Some((group_id, slot_key)) = slot_pre else {
				continue;
			};
			slot_of.entry((group.clone(), span.start)).or_insert_with(|| {
				keys.push(WindowStateKey::new(self.family, *group_id, slot_key.clone()));
				keys.len() - 1
			});
			bucket_starts.entry(group.clone()).or_default().insert(span.start);
		}
		for (group, starts) in bucket_starts {
			let meta = meta_loaded.get(&group);
			let earliest = *starts.first().expect("a group in the map holds a bucket");
			let newest = *starts.last().expect("a group in the map holds a bucket");
			let mut windows: BTreeSet<S> = starts;
			if let Some(meta) = meta {
				windows.extend(meta.windows.range(earliest..).map(|(start, _)| *start));
			}
			if let Some(immutable) = self.immutable {
				let hw = meta.and_then(|meta| meta.high_water).map_or(newest, |hw| hw.max(newest));
				let mut known: BTreeSet<S> = windows.clone();
				if let Some(meta) = meta {
					known.extend(meta.windows.keys().copied());
				}
				windows.extend(known.into_iter().take_while(|first| hw.span_since(*first) > immutable));
			}
			for start in windows {
				slot_of.entry((group.clone(), start)).or_insert_with(|| {
					let slot_key = row_key(&group, start);
					keys.push(WindowStateKey::new(self.family, GroupId::of(&slot_key), slot_key));
					keys.len() - 1
				});
			}
		}
		(keys, slot_of)
	}

	fn resolve_survivor_rows<K>(
		&mut self,
		buckets: &TumblingBuckets<G, S, Accumulator::Contributions>,
		meta_loaded: &MetaLoaded<G, S, Carry, Output>,
		row_key: &K,
	) -> Result<SlotResolved, ValueError>
	where
		K: Fn(&G, S) -> EncodedKey,
	{
		let mut survivor_keys: Vec<EncodedKey> = Vec::new();
		let mut slot_survives: Vec<bool> = Vec::with_capacity(buckets.len());
		for (group, span) in buckets.keys() {
			let meta = meta_loaded.get(group);
			let past_immutable = matches!(meta.and_then(|m| m.immutable_up_to), Some(s) if span.start <= s);
			let survives = !past_immutable;
			slot_survives.push(survives);
			if survives {
				survivor_keys.push(row_key(group, span.start));
			}
		}
		let mut resolved_rows = survivor_keys.into_iter().map(|key| (GroupId::of(&key), key));
		Ok(slot_survives
			.into_iter()
			.map(|survives| {
				if survives {
					resolved_rows.next()
				} else {
					None
				}
			})
			.collect())
	}
}

#[cfg(test)]
mod tests {
	use std::{collections::HashMap, ops::Bound};

	use reifydb_codec::row::{operator::state::decode, pod::EncodedPodRow};
	use reifydb_core::{
		key::operator::{
			keyspace::due::FORGOTTEN_AT_FLUSH,
			state::{GroupStateKey, GroupStateRange, KeyspaceId, KeyspaceMask, OperatorStateKey},
		},
		state::{
			batch::StateBatch,
			per_key,
			timer::{GroupSweep, TimerKind, TimerStore},
		},
	};
	use reifydb_value::{
		factory::time::{at_millis, millis},
		value::{datetime::DateTime, duration::Duration, row_number::RowNumber},
	};

	use super::*;
	use crate::{
		factory::coord::event_coord_at_millis,
		operator::state::{seal::coord::Coord, test_utils::test::inner_bytes},
		window::{
			accumulator::{AccumulatorOp, invertible::entry_map::EntryMapAccumulator, testkit::events},
			coord::ByDateTime,
			engine::config::WindowEngineConfig,
		},
	};

	// Allocates a distinct row number per key; the state.rs mock collapses every key onto row 1,
	// which would alias all window accumulators and defeat a storage-bound test.
	#[derive(Default)]
	struct CountingStore {
		data: HashMap<Vec<u8>, EncodedPodRow>,
		rows: HashMap<(GroupId, Vec<u8>), RowNumber>,
		next_row: u64,
		forgets: bool,
		meta_rows_read: usize,
		range_reads: usize,
	}

	impl CountingStore {
		fn keyspace_count(&self, keyspace: KeyspaceId) -> usize {
			self.data
				.keys()
				.filter(|k| {
					OperatorStateKey::decode_inner(k).is_some_and(|(_, found, _)| found == keyspace)
				})
				.count()
		}

		fn accumulator_count(&self) -> usize {
			// Meta and the due index share the store, so count only the accumulator keyspace.
			self.keyspace_count(KeyspaceId::ACCUMULATOR)
		}

		fn meta_entry_count(&self) -> usize {
			self.keyspace_count(KeyspaceId::WINDOW_META)
		}

		fn is_meta(key: &[u8]) -> bool {
			OperatorStateKey::decode_inner(key)
				.is_some_and(|(_, found, _)| found == KeyspaceId::WINDOW_META)
		}

		fn row_mapping_count(&self) -> usize {
			// One mapping is minted per (group, window), so this is what proves a sealed window
			// forgets its own.
			self.rows.len()
		}

		fn drop_group_data_entries(&mut self) -> usize {
			// Phase-1 reclamation clears every data keyspace inside a real group but leaves the root group
			// alone; row-number mappings live outside `data` and survive it the same way production does.
			let keys: Vec<Vec<u8>> = self
				.data
				.keys()
				.filter(|k| {
					OperatorStateKey::decode_inner(k)
						.is_some_and(|(group, found, _)| !group.is_root() && found.is_data())
				})
				.cloned()
				.collect();
			for key in &keys {
				self.data.remove(key);
			}
			keys.len()
		}
	}

	impl TimerStore for CountingStore {
		fn arm_timer(&mut self, _due: DateTime, _kind: TimerKind, _key: &EncodedKey) -> Result<(), ValueError> {
			unreachable!("the window engine never arms timers; only the shell above it does")
		}

		fn disarm_timer(
			&mut self,
			_due: DateTime,
			_kind: TimerKind,
			_key: &EncodedKey,
		) -> Result<(), ValueError> {
			unreachable!("the window engine never disarms timers; only the shell above it does")
		}

		fn flow_watermark(&mut self) -> Result<Option<DateTime>, ValueError> {
			Ok(None)
		}
	}

	impl CountingStore {
		fn row_number_for(&mut self, group: GroupId, key: &EncodedKey) -> (RowNumber, bool) {
			let slot_key = (group, key.as_bytes().to_vec());
			if let Some(rn) = self.rows.get(&slot_key) {
				return (*rn, false);
			}
			self.next_row += 1;
			let rn = RowNumber(self.next_row);
			self.rows.insert(slot_key, rn);
			(rn, true)
		}
	}

	impl StateStore for CountingStore {
		fn state_forgets_groups(&self) -> bool {
			self.forgets
		}

		fn state_get(&mut self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, ValueError> {
			self.meta_rows_read += keys
				.iter()
				.filter(|key| Self::is_meta(key.as_slice()) && self.data.contains_key(key.as_slice()))
				.count();
			Ok(keys.iter().map(|key| self.data.get(key.as_slice()).cloned()).collect())
		}
		fn state_page_inner(
			&mut self,
			range: GroupStateRange,
			limit: Option<usize>,
		) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
			self.range_reads += 1;
			let range = inner_bytes(range);
			let after_start = |k: &[u8]| match &range.start {
				Bound::Included(s) => k >= s.as_bytes(),
				Bound::Excluded(s) => k > s.as_bytes(),
				Bound::Unbounded => true,
			};
			let before_end = |k: &[u8]| match &range.end {
				Bound::Included(e) => k <= e.as_bytes(),
				Bound::Excluded(e) => k < e.as_bytes(),
				Bound::Unbounded => true,
			};
			let mut matched: Vec<(Vec<u8>, EncodedPodRow)> = self
				.data
				.iter()
				.filter(|(k, _)| after_start(k) && before_end(k))
				.map(|(k, v)| (k.clone(), v.clone()))
				.collect();
			matched.sort_by(|a, b| a.0.cmp(&b.0));
			if let Some(limit) = limit {
				matched.truncate(limit);
			}
			self.meta_rows_read += matched.iter().filter(|(k, _)| Self::is_meta(k)).count();
			Ok(matched
				.into_iter()
				.map(|(k, b)| {
					let k = GroupStateKey::from_framed(EncodedKey::new(k))
						.expect("fake store holds an unframed state key");
					(k, b)
				})
				.collect())
		}
		fn get_or_create_row_numbers(
			&mut self,
			group: GroupId,
			keys: &[EncodedKey],
		) -> Result<Vec<(RowNumber, bool)>, ValueError> {
			Ok(keys.iter().map(|key| self.row_number_for(group, key)).collect())
		}
		fn get_or_create_row_numbers_for_groups(
			&mut self,
			groups: &[GroupId],
		) -> Result<Vec<(RowNumber, bool)>, ValueError> {
			Ok(groups
				.iter()
				.map(|group| self.row_number_for(*group, &EncodedKey::new(Vec::new())))
				.collect())
		}

		fn mint_row_numbers(&mut self, count: usize) -> Result<RowNumber, ValueError> {
			let first = self.next_row + 1;
			self.next_row += count as u64;
			Ok(RowNumber(first))
		}

		fn get_row_numbers_for_groups(
			&mut self,
			groups: &[GroupId],
		) -> Result<Vec<Option<RowNumber>>, ValueError> {
			Ok(groups.iter().map(|group| self.rows.get(&(*group, Vec::new())).copied()).collect())
		}

		fn set_row_numbers_for_groups(&mut self, rows: &[(GroupId, RowNumber)]) -> Result<(), ValueError> {
			for (group, row) in rows {
				self.rows.insert((*group, Vec::new()), *row);
			}
			Ok(())
		}

		fn get_row_numbers(
			&mut self,
			group: GroupId,
			keys: &[EncodedKey],
		) -> Result<Vec<Option<RowNumber>>, ValueError> {
			Ok(keys.iter().map(|key| self.rows.get(&(group, key.as_bytes().to_vec())).copied()).collect())
		}

		fn state_remove(&mut self, keys: &[GroupStateKey]) -> Result<(), ValueError> {
			for key in keys {
				self.data.remove(key.as_slice());
			}
			Ok(())
		}

		fn state_batch(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, ValueError> {
			per_key::read_batch(self, keys)
		}

		fn state_write_batch(&mut self, batch: StateBatch) -> Result<(), ValueError> {
			per_key::write_batch(self, batch)
		}

		fn state_set(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), ValueError> {
			for (key, payload) in rows {
				self.data.insert(key.as_slice().to_vec(), payload);
			}
			Ok(())
		}

		fn group_sweep(
			&mut self,
			groups: &[GroupId],
			limit: usize,
			keyspaces: KeyspaceMask,
		) -> Result<GroupSweep, ValueError> {
			per_key::group_sweep(self, groups, limit, keyspaces)
		}

		fn remove_row_number(&mut self, group: GroupId, keys: &[EncodedKey]) -> Result<(), ValueError> {
			for key in keys {
				self.rows.remove(&(group, key.as_bytes().to_vec()));
			}
			Ok(())
		}

		fn remove_row_number_for_group(&mut self, groups: &[GroupId]) -> Result<(), ValueError> {
			for group in groups {
				self.rows.remove(&(*group, Vec::new()));
			}
			Ok(())
		}

		fn batch_time(&self) -> DateTime {
			DateTime::EPOCH
		}
	}

	type Engine = TumblingCarryEngine<String, ByDateTime, EntryMapAccumulator<u64, f64>, f64, f64>;

	const WINDOW: u64 = 60;

	fn window_at(millis: u64) -> ByDateTime {
		event_coord_at_millis(i64::try_from(millis).expect("test window offset fits in i64 milliseconds"))
	}

	fn order(millis: u64) -> u64 {
		window_at(millis).to_order()
	}

	fn carry_config(immutable: Option<Duration>) -> TumblingCarryConfig<ByDateTime> {
		TumblingCarryConfig::builder(WindowEngineConfig::builder().build()).immutable(immutable).build()
	}

	fn idle_config(idle_forget: Duration) -> TumblingCarryConfig<ByDateTime> {
		TumblingCarryConfig::builder(WindowEngineConfig::builder().build())
			.idle_forget(Some(idle_forget))
			.build()
	}

	fn feed(engine: &mut Engine, store: &mut CountingStore, ws: ByDateTime, price: f64) {
		// One event per batch, so the high-water mark advances one window per call.
		let _ = feed_group(engine, store, "BTC", ws, price);
	}

	// Distinct groups get distinct accumulator rows, which is what the eviction test needs to
	// overflow the 8-slot accumulator cache.
	fn feed_group(
		engine: &mut Engine,
		store: &mut CountingStore,
		group: &str,
		ws: ByDateTime,
		price: f64,
	) -> Vec<WindowResult<String, ByDateTime, f64>> {
		let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
		let span = WindowSpan::for_coord(ws, millis(WINDOW));
		buckets.insert((group.to_string(), span), events([(AccumulatorOp::Add, (ws.to_order(), price))]));
		let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
		engine.apply(
			store,
			buckets,
			&order,
			|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
			EntryMapAccumulator::<u64, f64>::default,
			|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
				(!v.is_empty()).then(|| v.values().sum::<f64>())
			},
			|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
		)
		.expect("apply")
	}

	#[test]
	fn immutable_folds_old_windows_and_forgets_accumulator_rows() {
		// With a 2-window immutable span, older windows must fold into the O(1) carry scalar and
		// drop their accumulator row, so the live row count stays bounded by the span rather
		// than growing with the number of windows seen.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(Some(millis(2 * WINDOW))));
		for i in 0..60u64 {
			feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
		}
		assert!(
			store.accumulator_count() <= 4,
			"folded windows must forget their accumulator rows; found {} live rows after 60 windows",
			store.accumulator_count()
		);
	}

	#[test]
	fn immutable_folds_old_windows_and_forgets_row_number_mappings() {
		// The per-(group, window) mapping is keyed by row_key, not row_number, so accumulator
		// eviction does not forget it. Folding past the immutable limit must drop it alongside the
		// accumulator or the mapping keyspace grows per window forever.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(Some(millis(2 * WINDOW))));
		for i in 0..60u64 {
			feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
		}
		assert!(
			store.row_mapping_count() <= 4,
			"folded windows must forget their row-number mappings; found {} live mappings after 60 windows",
			store.row_mapping_count()
		);
	}

	#[test]
	fn a_window_whose_state_was_forgotten_updates_its_row_rather_than_inserting_a_second() {
		// The data phase takes the accumulator; the root-held meta keeps the window entry and its row, so a
		// second insert would duplicate a live row.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		let published = feed_group(&mut engine, &mut store, "BTC", event_coord_at_millis(0), 5.0);
		assert_eq!(published.len(), 1);
		assert!(matches!(published[0].kind, EmitKind::Insert), "precondition: the window publishes once");

		assert!(store.drop_group_data_entries() > 0, "precondition: the sweep must have erased something");
		assert_eq!(
			store.row_mapping_count(),
			0,
			"the row lives in the window entry, so the hot path writes no mapping"
		);

		let mut engine = Engine::new(carry_config(None));
		let republished = feed_group(&mut engine, &mut store, "BTC", event_coord_at_millis(0), 3.0);

		assert_eq!(republished.len(), 1);
		assert_eq!(
			republished[0].kind,
			EmitKind::Update,
			"the published row survived the sweep, so this is an update and not a second insert"
		);
		assert_eq!(
			republished[0].row_number, published[0].row_number,
			"the woken window keeps the row it published"
		);
	}

	#[test]
	fn every_successive_window_emits_its_own_result() {
		// Production symptom: a `apply twap { window_duration: '1m' }` ladder over an advancing
		// event-time stream published output for the first window only and then froze, while its
		// source view kept advancing. Every existing test here feeds many windows but only asserts
		// on reclamation counts, so a driver that stops emitting after the first window passes them
		// all. Each successive window carries its own events, so each must publish its own row.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		let mut emitted_windows = Vec::new();
		for i in 0..5u64 {
			let out = feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64 + 1.0);
			println!(
				"[win-probe] fed window_start={} results={} kinds={:?}",
				i * WINDOW,
				out.len(),
				out.iter().map(|r| (r.span.start, r.kind)).collect::<Vec<_>>()
			);
			if !out.is_empty() {
				emitted_windows.push(i * WINDOW);
			}
		}
		assert_eq!(
			emitted_windows,
			vec![0, WINDOW, 2 * WINDOW, 3 * WINDOW, 4 * WINDOW],
			"each window that received an event must publish; a ladder that stops after the first \
			 window is the production stall"
		);
	}

	fn seal_key(group: &String, window: ByDateTime) -> EncodedKey {
		EncodedKey::builder().str(group).u64(window.to_order()).build()
	}

	fn feed_carrying(
		engine: &mut Engine,
		store: &mut CountingStore,
		window_start: ByDateTime,
		ts: u64,
		price: f64,
	) -> Vec<WindowResult<String, ByDateTime, f64>> {
		let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
		let span = WindowSpan::for_coord(window_start, millis(WINDOW));
		buckets.insert(("BTC".to_string(), span), events([(AccumulatorOp::Add, (ts, price))]));
		let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
		engine.apply(
			store,
			buckets,
			&order,
			seal_key,
			EntryMapAccumulator::<u64, f64>::default,
			|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, p: Option<&f64>| {
				Some(v.values().sum::<f64>() + p.copied().unwrap_or(1000.0))
			},
			|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
		)
		.expect("apply")
	}

	const KNOWN_PAIRS: u64 = 3_000;

	fn seal_until_drained(engine: &mut Engine, store: &mut CountingStore, first_admitted: ByDateTime) {
		// One call may stop at its page or budget, so the helper must call past the largest backlog or a window
		// stays open.
		for _ in 0..(KNOWN_PAIRS / 256 + 2) {
			engine.seal_due(store, first_admitted, seal_key).unwrap();
		}
	}

	fn known_pairs_with_every_window_sealed() -> (Engine, CountingStore) {
		// Every pair must have traded once and sealed, otherwise the store holds no idle pairs for a later seal
		// to skip.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for pair in 0..KNOWN_PAIRS {
			feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(0), 1.0);
		}
		seal_until_drained(&mut engine, &mut store, window_at(WINDOW));
		assert_eq!(store.accumulator_count(), 0, "precondition: every first window must be sealed");
		(engine, store)
	}

	#[test]
	fn a_seal_reads_only_the_metas_of_pairs_with_a_window_to_seal() {
		// A seal must read one meta per pair that seals a window, otherwise every minute costs a pass over
		// every pair ever seen.
		let (mut engine, mut store) = known_pairs_with_every_window_sealed();
		for pair in 0..10u64 {
			feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(WINDOW), 2.0);
		}
		store.meta_rows_read = 0;

		seal_until_drained(&mut engine, &mut store, window_at(2 * WINDOW));

		assert_eq!(store.accumulator_count(), 0, "the ten traded windows must be sealed");
		assert_eq!(store.meta_rows_read, 10, "ten pairs sealed a window among {KNOWN_PAIRS} known pairs");
	}

	#[test]
	fn a_seal_with_no_window_below_the_watermark_reads_no_meta() {
		// A pair whose only open window is still admitted must not wake the seal, otherwise live trading alone
		// triggers the pass.
		let (mut engine, mut store) = known_pairs_with_every_window_sealed();
		feed_group(&mut engine, &mut store, "P0", window_at(5 * WINDOW), 2.0);
		store.meta_rows_read = 0;

		seal_until_drained(&mut engine, &mut store, window_at(2 * WINDOW));

		assert_eq!(store.accumulator_count(), 1, "the admitted window must stay open");
		assert_eq!(store.meta_rows_read, 0);
	}

	#[test]
	fn a_pair_that_trades_again_after_all_its_windows_sealed_is_sealed_again() {
		// A returning pair must be found by the next seal, otherwise its windows stay open forever and never
		// free their state.
		let (mut engine, mut store) = known_pairs_with_every_window_sealed();
		feed_group(&mut engine, &mut store, "P7", window_at(3 * WINDOW), 2.0);
		assert_eq!(store.accumulator_count(), 1, "precondition: the returning pair must hold one open window");

		seal_until_drained(&mut engine, &mut store, window_at(4 * WINDOW));

		assert_eq!(store.accumulator_count(), 0);
		assert_eq!(store.meta_entry_count() as u64, KNOWN_PAIRS, "a seal must keep every pair's carry");
	}

	#[test]
	fn a_pair_with_open_windows_owns_exactly_one_due_row_at_its_oldest_window() {
		// A pair must own one due row at its oldest open window, otherwise a seal either misses the pair or
		// reads it twice.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..3u64 {
			feed_group(&mut engine, &mut store, "P", window_at(i * WINDOW), 1.0);
		}
		feed_group(&mut engine, &mut store, "Q", window_at(0), 1.0);
		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 2, "one row per pair, not per window");
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));

		engine.seal_due(&mut store, window_at(2 * WINDOW), seal_key).unwrap();

		assert_eq!(
			store.keyspace_count(KeyspaceId::TUMBLING_SEAL),
			1,
			"a pair with no open window owns no row"
		);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(2 * WINDOW)));

		feed_group(&mut engine, &mut store, "Q", window_at(3 * WINDOW), 1.0);
		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 2, "a returning pair must be listed again");

		engine.seal_due(&mut store, window_at(10 * WINDOW), seal_key).unwrap();

		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
		assert_eq!(store.accumulator_count(), 0);
	}

	#[test]
	fn a_seal_backlog_drains_one_batch_per_call_and_reports_what_is_still_due() {
		// One call must stop at the batch size and leave the rest listed, otherwise a backlog lands in one call
		// or is lost.
		let mut store = CountingStore::default();
		let config = TumblingCarryConfig::builder(WindowEngineConfig::builder().due_batch(2).build()).build();
		let mut engine = Engine::new(config);
		for pair in 0..5u64 {
			feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(0), 1.0);
		}

		let mut open_after_each_call = Vec::new();
		for _ in 0..3 {
			engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();
			open_after_each_call
				.push((store.accumulator_count(), engine.earliest_seal(&mut store).unwrap()));
		}

		assert_eq!(open_after_each_call, vec![(3, Some(order(0))), (1, Some(order(0))), (0, None)]);
	}

	#[test]
	fn the_earliest_seal_is_answered_from_memory_until_the_oldest_due_row_moves() {
		// The oldest due row must be held in memory between moves, otherwise every apply pays a store read to
		// re-arm the seal timer.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
		feed_group(&mut engine, &mut store, "Q", window_at(WINDOW), 1.0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
		assert!(store.range_reads > 0, "precondition: the first answer must come from the store");

		feed_group(&mut engine, &mut store, "P", window_at(0), 2.0);
		feed_group(&mut engine, &mut store, "R", window_at(2 * WINDOW), 1.0);
		store.range_reads = 0;
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
		assert_eq!(store.range_reads, 0, "a later pair must not send the engine back to the store");

		engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

		assert_eq!(
			engine.earliest_seal(&mut store).unwrap(),
			Some(order(WINDOW)),
			"once the oldest row is sealed away the answer must move to the next pair"
		);
	}

	fn retract_group(engine: &mut Engine, store: &mut CountingStore, group: &str, ws: ByDateTime, price: f64) {
		// The retraction must name the same entry the feed added, otherwise the window never empties.
		let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
		let span = WindowSpan::for_coord(ws, millis(WINDOW));
		buckets.insert((group.to_string(), span), events([(AccumulatorOp::Remove, (ws.to_order(), price))]));
		let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
		engine.apply(
			store,
			buckets,
			&order,
			|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
			EntryMapAccumulator::<u64, f64>::default,
			|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
				(!v.is_empty()).then(|| v.values().sum::<f64>())
			},
			|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
		)
		.expect("apply");
	}

	#[test]
	fn a_late_row_that_opens_an_older_window_moves_the_due_row_back_to_it() {
		// The due row must move back to the older window, otherwise that window waits for the newer one to
		// seal.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		feed_group(&mut engine, &mut store, "P", window_at(2 * WINDOW), 1.0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(2 * WINDOW)));

		feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);

		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 1, "the pair must still own one row");
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
		assert_eq!(
			Engine::new(carry_config(None)).earliest_seal(&mut store).unwrap(),
			Some(order(0)),
			"the stored row must agree with the engine's memory"
		);
	}

	#[test]
	fn a_retraction_that_empties_the_oldest_window_moves_the_due_row_to_the_next_one() {
		// The due row must follow the oldest open window, otherwise it names a window that no longer exists.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
		feed_group(&mut engine, &mut store, "P", window_at(WINDOW), 2.0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));

		retract_group(&mut engine, &mut store, "P", window_at(0), 1.0);

		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 1, "the pair must still own one row");
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(WINDOW)));
		assert_eq!(
			Engine::new(carry_config(None)).earliest_seal(&mut store).unwrap(),
			Some(order(WINDOW)),
			"the stored row must agree with the engine's memory"
		);
	}

	#[test]
	fn a_retraction_that_empties_the_only_window_leaves_no_due_row() {
		// A pair with no open window must own no due row, otherwise every seal loads a meta with nothing to
		// fold.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));

		retract_group(&mut engine, &mut store, "P", window_at(0), 1.0);

		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
	}

	#[test]
	fn an_immutable_fold_inside_an_apply_moves_the_due_row_past_the_folded_windows() {
		// A fold inside an apply must move the due row, otherwise the seal later loads a pair for windows
		// already folded.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(Some(millis(2 * WINDOW))));
		for i in 0..6u64 {
			feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
		}

		assert_eq!(store.accumulator_count(), 3, "precondition: windows 0 to 2 must be folded");
		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 1, "the pair must still own one row");
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(3 * WINDOW)));
		assert_eq!(
			Engine::new(carry_config(None)).earliest_seal(&mut store).unwrap(),
			Some(order(3 * WINDOW)),
			"the stored row must agree with the engine's memory"
		);
	}

	#[test]
	fn a_fresh_engine_seals_the_due_rows_an_earlier_engine_left_in_the_store() {
		// After a restart the seal must work from the stored rows alone, otherwise windows open at shutdown
		// never seal.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
		feed_group(&mut engine, &mut store, "Q", window_at(0), 1.0);

		let mut engine = Engine::new(carry_config(None));
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), Some(order(0)));
		engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

		assert_eq!(store.accumulator_count(), 0);
		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
	}

	#[test]
	fn a_due_row_whose_meta_is_missing_fails_the_seal() {
		// A due row with no meta must fail loud, otherwise its windows stay open silently forever.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		feed_group(&mut engine, &mut store, "P", window_at(0), 1.0);
		store.data.retain(|key, _| !CountingStore::is_meta(key));

		let err = engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap_err();

		assert!(format!("{err:?}").contains("names a group with no meta"), "unexpected error: {err:?}");
	}

	#[test]
	fn a_backlog_with_a_forget_set_drains_both_without_sealing_a_window_twice() {
		// The due list and the idle sweep must not both act on one pair, otherwise a window is freed or dropped
		// twice.
		let mut store = CountingStore::default();
		let config = TumblingCarryConfig::builder(WindowEngineConfig::builder().due_batch(2).build())
			.idle_forget(Some(millis(10 * WINDOW)))
			.build();
		let mut engine = Engine::new(config);
		for pair in 0..5u64 {
			feed_group(&mut engine, &mut store, &format!("P{pair}"), window_at(0), 1.0);
		}

		let mut dropped = 0;
		for _ in 0..4 {
			dropped += engine.seal_due(&mut store, window_at(20 * WINDOW), seal_key).unwrap();
		}

		assert_eq!(dropped, 5, "every idle pair must be dropped exactly once");
		assert_eq!(store.accumulator_count(), 0);
		assert_eq!(store.keyspace_count(KeyspaceId::TUMBLING_SEAL), 0);
		assert_eq!(store.meta_entry_count(), 0);
		assert_eq!(engine.earliest_seal(&mut store).unwrap(), None);
	}

	#[test]
	fn a_seal_folds_every_window_below_the_output_watermark_of_every_group_and_forgets_its_rows() {
		// Without immutable only the seal can free a window; every group's windows below first admitted must
		// lose both the accumulator row and the row-number mapping, and later windows must be left alone.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
			feed_group(&mut engine, &mut store, "ETH", window_at(i * WINDOW), i as f64);
		}
		assert_eq!(
			(store.accumulator_count(), store.row_mapping_count()),
			(20, 0),
			"carry keeps rows in its window entries, never in mappings"
		);

		let dropped = engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();

		assert_eq!(dropped, 0, "both groups still have windows at or past first admitted");
		assert_eq!(store.accumulator_count(), 10, "windows 5..9 of each group must keep their accumulators");
		assert_eq!(store.row_mapping_count(), 0, "a seal must not mint a mapping for a folded window");
		assert_eq!(store.meta_entry_count(), 2, "a group with live windows keeps its meta");
	}

	#[test]
	fn a_seal_keeps_the_window_that_starts_exactly_at_the_output_watermark() {
		// A window is sealed only when it starts strictly below first admitted, the same test the driver
		// applies to incoming rows; folding the boundary window would drop a window that still takes rows.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..3u64 {
			feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
		}

		engine.seal_due(&mut store, window_at(WINDOW), seal_key).unwrap();

		assert_eq!(store.accumulator_count(), 2, "only the window below first admitted folds");
	}

	#[test]
	fn a_seal_frees_the_windows_of_a_dead_group_before_it_drops_the_meta() {
		// Dropping the meta first would orphan every accumulator row the group still holds, with nothing left
		// that can find them.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(idle_config(millis(10 * WINDOW)));
		for i in 0..10u64 {
			feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
		}

		let dropped = engine.seal_due(&mut store, window_at(100 * WINDOW), seal_key).unwrap();

		assert_eq!(dropped, 1);
		assert_eq!(store.accumulator_count(), 0, "a dead group must not leave accumulator rows behind");
		assert_eq!(store.row_mapping_count(), 0, "a dead group must not leave row-number mappings behind");
		assert_eq!(store.meta_entry_count(), 0);
	}

	#[test]
	fn an_idle_group_keeps_its_meta_and_carries_its_sealed_close_into_its_next_window() {
		// Dropping an idle group's meta loses its carry, so its next window would restart from nothing.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
		}

		let dropped = engine.seal_due(&mut store, window_at(100 * WINDOW), seal_key).unwrap();

		assert_eq!(dropped, 0, "without forget an idle group's meta must stay");
		assert_eq!(
			(store.accumulator_count(), store.row_mapping_count(), store.meta_entry_count()),
			(0, 0, 1),
			"an idle group must give back every window row and keep only its meta"
		);
		let results = feed_carrying(&mut engine, &mut store, window_at(200 * WINDOW), 200 * WINDOW, 100.0);
		let window_200 =
			results.iter().find(|r| r.span.start == window_at(200 * WINDOW)).expect("window 200 published");
		assert_eq!(
			window_200.value,
			100.0 + 9.0,
			"window 200 must carry in window 9's close across the idle gap"
		);
	}

	#[test]
	fn an_idle_group_keeps_its_meta_until_it_is_idle_past_first_admitted_by_more_than_forget() {
		// Dropping at first admitted loses the carry forget keeps, and never dropping leaks it.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(idle_config(millis(10 * WINDOW)));
		for i in 0..10u64 {
			feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
		}

		let kept = engine.seal_due(&mut store, window_at(19 * WINDOW), seal_key).unwrap();
		assert_eq!(
			(kept, store.meta_entry_count()),
			(0, 1),
			"window 9 plus a 10-window forget is not below 19"
		);
		let dropped = engine.seal_due(&mut store, window_at(20 * WINDOW), seal_key).unwrap();
		assert_eq!((dropped, store.meta_entry_count()), (1, 0), "window 9 plus a 10-window forget is below 20");

		let results = feed_carrying(&mut engine, &mut store, window_at(30 * WINDOW), 30 * WINDOW, 100.0);
		let window_30 =
			results.iter().find(|r| r.span.start == window_at(30 * WINDOW)).expect("window 30 published");
		assert_eq!(
			window_30.value,
			100.0 + 1000.0,
			"a dropped meta carries nothing, so the next window starts fresh"
		);
	}

	#[test]
	fn a_group_that_appears_after_every_other_went_idle_still_folds() {
		// An idle meta parks the sweep low water, so a later group must lower it or never fold.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..3u64 {
			feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
		}
		engine.seal_due(&mut store, window_at(10 * WINDOW), seal_key).unwrap();
		for i in 20..24u64 {
			feed_group(&mut engine, &mut store, "ETH", window_at(i * WINDOW), i as f64);
		}
		assert_eq!(store.accumulator_count(), 4, "precondition: only ETH's four windows hold rows");

		engine.seal_due(&mut store, window_at(30 * WINDOW), seal_key).unwrap();

		assert_eq!(store.accumulator_count(), 0, "ETH's windows are all below first admitted and must fold");
	}

	#[test]
	fn a_window_after_the_seal_still_carries_in_from_the_folded_windows() {
		// The carry a folded window produced is what its successor starts from; a fold that lost it would make
		// the first live window compute as if the group had just begun.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
		}
		engine.seal_due(&mut store, window_at(9 * WINDOW), seal_key).unwrap();

		let results = feed_carrying(&mut engine, &mut store, window_at(9 * WINDOW), 9 * WINDOW + 1, 100.0);

		let window_9 =
			results.iter().find(|r| r.span.start == window_at(9 * WINDOW)).expect("window 9 recomputed");
		assert_eq!(window_9.value, 109.0 + 8.0, "window 9 must carry in window 8's close, not restart");
	}

	#[test]
	fn a_forgetting_store_gets_one_marker_per_closed_window_and_keeps_the_rows_for_the_flush() {
		// deleting inline as well would put the cost back on the hot path that forgetting at flush exists to
		// clear
		let mut store = CountingStore {
			forgets: true,
			..CountingStore::default()
		};
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
		}

		engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();

		assert_eq!(store.keyspace_count(KeyspaceId::FORGET_PASS_QUEUE), 5, "every closed window must be named");
		assert!(
			store.data.iter().all(|(key, row)| {
				!OperatorStateKey::decode_inner(key)
					.is_some_and(|(_, keyspace, _)| keyspace == KeyspaceId::FORGET_PASS_QUEUE)
					|| row.body() == FORGOTTEN_AT_FLUSH
			}),
			"a queue row without the marker would be drained inline instead"
		);
		assert_eq!(store.accumulator_count(), 10, "the rows belong to the flush now");
		assert_eq!(store.row_mapping_count(), 0, "carry writes no mapping for the flush to carry");
		assert_eq!(store.meta_entry_count(), 1, "the group itself stays open");
	}

	#[test]
	fn a_store_that_cannot_forget_at_flush_deletes_inline_and_writes_no_marker() {
		// a marker on a tier without a forgetting flush is never acted on, so the window would leak for good
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed_group(&mut engine, &mut store, "BTC", window_at(i * WINDOW), i as f64);
		}

		engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();

		assert_eq!(store.keyspace_count(KeyspaceId::FORGET_PASS_QUEUE), 0);
		assert_eq!(store.accumulator_count(), 5);
	}

	#[test]
	fn a_late_event_after_a_forget_cannot_bring_the_closed_window_back() {
		// a row written after the flush deleted its group would never be deleted again
		let mut store = CountingStore {
			forgets: true,
			..CountingStore::default()
		};
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
		}
		engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();
		let before = (store.accumulator_count(), store.row_mapping_count());

		let results = feed_carrying(&mut engine, &mut store, window_at(2 * WINDOW), 2 * WINDOW + 1, 100.0);

		assert!(results.is_empty(), "a closed window must not publish again");
		assert_eq!((store.accumulator_count(), store.row_mapping_count()), before);
	}

	#[test]
	fn a_window_folded_by_a_seal_takes_no_further_events() {
		// Without the fold persisted, a late event recreates the folded window's rows and nothing frees them.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed_carrying(&mut engine, &mut store, window_at(i * WINDOW), i * WINDOW, i as f64);
		}
		engine.seal_due(&mut store, window_at(5 * WINDOW), seal_key).unwrap();
		let before = (store.accumulator_count(), store.row_mapping_count());

		let results = feed_carrying(&mut engine, &mut store, window_at(2 * WINDOW), 2 * WINDOW + 1, 100.0);

		assert!(results.is_empty(), "a folded window must not publish again");
		assert_eq!(
			(store.accumulator_count(), store.row_mapping_count()),
			before,
			"a late event for a folded window must not recreate its rows"
		);
	}

	#[test]
	fn successive_seals_keep_folding_as_the_output_watermark_rises() {
		// A pass that found nothing more to fold must not stop later passes: first admitted only moves up, and
		// each move seals more of the same group's windows.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..10u64 {
			feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
		}

		engine.seal_due(&mut store, window_at(3 * WINDOW), seal_key).unwrap();
		assert_eq!(store.accumulator_count(), 7);
		engine.seal_due(&mut store, window_at(3 * WINDOW), seal_key).unwrap();
		assert_eq!(store.accumulator_count(), 7, "a repeat at the same first admitted changes nothing");
		engine.seal_due(&mut store, window_at(6 * WINDOW), seal_key).unwrap();

		assert_eq!(store.accumulator_count(), 4, "a higher first admitted must fold the newly sealed windows");
	}

	#[test]
	fn without_immutable_every_window_accumulator_is_kept() {
		// The contrast that proves the bound above comes from folding and not some other cap: with
		// no immutable configured the engine keeps every window's accumulator forever.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		for i in 0..60u64 {
			feed(&mut engine, &mut store, window_at(i * WINDOW), i as f64);
		}
		assert_eq!(
			store.accumulator_count(),
			60,
			"with no immutable the carry engine keeps every window's accumulator row"
		);
	}

	#[test]
	fn terminal_remove_after_restart_uses_persisted_last_output() {
		// A carry window's withdrawn value cannot be recomputed from its own surviving state: an
		// emptied accumulator finalizes to nothing, and the output also depended on the value
		// carried in from earlier windows. `last_output` must therefore be durable, not ephemeral.
		let mut store = CountingStore::default();

		let mut engine = Engine::new(carry_config(None));
		feed(&mut engine, &mut store, event_coord_at_millis(0), 5.0);

		let mut engine = Engine::new(carry_config(None));
		let span = WindowSpan::for_coord(event_coord_at_millis(0), millis(WINDOW));
		let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
		buckets.insert(
			("BTC".to_string(), span),
			events([(AccumulatorOp::Remove, (event_coord_at_millis(0).to_order(), 5.0))]),
		);
		let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
		let withdrawn: Vec<WindowResult<String, ByDateTime, f64>> = engine
			.apply(
				&mut store,
				buckets,
				&order,
				|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
				EntryMapAccumulator::<u64, f64>::default,
				|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
					(!v.is_empty()).then(|| v.values().sum::<f64>())
				},
				|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
			)
			.expect("apply");

		assert_eq!(withdrawn.len(), 1, "emptying the window emits exactly one terminal diff");
		assert_eq!(
			withdrawn[0].kind,
			EmitKind::Remove,
			"the window emptied under retraction, so the last published row must be withdrawn"
		);
		assert_eq!(
			withdrawn[0].value, 5.0,
			"the withdrawn value is the persisted last_output, recovered across the restart"
		);
	}

	#[test]
	fn last_output_survives_lru_eviction() {
		// The other way the persisted state is read back is LRU eviction, with no restart: the
		// accumulator cache holds 8 windows, so tracking more evicts the oldest and the next access
		// re-reads it from the store.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));

		let mut published_g00: Vec<WindowResult<String, ByDateTime, f64>> = Vec::new();
		for i in 0..11u64 {
			let group = format!("G{i:02}");
			let out = feed_group(&mut engine, &mut store, &group, event_coord_at_millis(0), (i + 1) as f64);
			if i == 0 {
				published_g00 = out;
			}
		}
		assert_eq!(published_g00.len(), 1);
		assert!(matches!(published_g00[0].kind, EmitKind::Insert));
		assert_eq!(published_g00[0].value, 1.0);

		// G00's window was pushed out of the 8-slot accumulator cache by the later groups, so the
		// engine must re-read its accumulator from the store to apply this retraction.
		let span = WindowSpan::for_coord(event_coord_at_millis(0), millis(WINDOW));
		let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
		buckets.insert(
			("G00".to_string(), span),
			events([(AccumulatorOp::Remove, (event_coord_at_millis(0).to_order(), 1.0))]),
		);
		let order: Vec<(String, WindowSpan<ByDateTime>)> = buckets.keys().cloned().collect();
		let withdrawn: Vec<WindowResult<String, ByDateTime, f64>> = engine
			.apply(
				&mut store,
				buckets,
				&order,
				|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
				EntryMapAccumulator::<u64, f64>::default,
				|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
					(!v.is_empty()).then(|| v.values().sum::<f64>())
				},
				|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
			)
			.expect("apply");

		assert_eq!(withdrawn.len(), 1, "emptying the evicted window emits exactly one terminal diff");
		assert_eq!(
			withdrawn[0].kind,
			EmitKind::Remove,
			"the evicted window emptied under retraction, so the last published row must be withdrawn"
		);
		assert_eq!(
			withdrawn[0].value, 1.0,
			"the withdrawn value is the persisted last_output for G00, recovered after eviction"
		);
		assert_eq!(
			withdrawn[0].row_number, published_g00[0].row_number,
			"the withdrawal targets the same row that was published for G00"
		);
	}

	#[test]
	fn row_numbers_follow_the_arrival_order_across_groups_not_the_group_order() {
		// Row numbers must follow arrival order, otherwise a ring buffer evicts the wrong group's window.
		let mut store = CountingStore::default();
		let mut engine = Engine::new(carry_config(None));
		let w0 = WindowSpan::for_coord(event_coord_at_millis(0), millis(WINDOW));
		let w1 = WindowSpan::for_coord(event_coord_at_millis(WINDOW as i64), millis(WINDOW));
		let mut buckets: TumblingBuckets<String, ByDateTime, Vec<(u64, f64)>> = BTreeMap::new();
		for (group, span, price) in [("A", w0, 1.0), ("B", w0, 2.0), ("A", w1, 3.0), ("B", w1, 4.0)] {
			buckets.insert(
				(group.to_string(), span),
				events([(AccumulatorOp::Add, (span.start.to_order(), price))]),
			);
		}
		let order: Vec<(String, WindowSpan<ByDateTime>)> = vec![
			("A".to_string(), w0),
			("B".to_string(), w0),
			("A".to_string(), w1),
			("B".to_string(), w1),
		];
		let results: Vec<WindowResult<String, ByDateTime, f64>> = engine
			.apply(
				&mut store,
				buckets,
				&order,
				|g: &String, w: ByDateTime| EncodedKey::builder().str(g).u64(w.to_order()).build(),
				EntryMapAccumulator::<u64, f64>::default,
				|_g: &String, _s: WindowSpan<ByDateTime>, v: &BTreeMap<u64, f64>, _p: Option<&f64>| {
					(!v.is_empty()).then(|| v.values().sum::<f64>())
				},
				|v: &BTreeMap<u64, f64>, _p: Option<&f64>| v.last_key_value().map(|(_, val)| *val),
			)
			.expect("apply");

		assert_eq!(results.len(), 4, "every opened window publishes exactly once");
		assert!(
			results.iter().all(|r| r.kind == EmitKind::Insert),
			"every window is new, so every emit is an insert"
		);
		let mut by_row: Vec<(u64, String, ByDateTime)> =
			results.iter().map(|r| (r.row_number.0, r.group.clone(), r.span.start)).collect();
		by_row.sort();
		let numbered: Vec<(String, ByDateTime)> = by_row.into_iter().map(|(_, g, s)| (g, s)).collect();
		assert_eq!(
			numbered,
			vec![
				("A".to_string(), w0.start),
				("B".to_string(), w0.start),
				("A".to_string(), w1.start),
				("B".to_string(), w1.start)
			],
			"row numbers must rise in arrival order, interleaving the groups, exactly like the native window"
		);
	}

	#[test]
	fn carry_meta_projects_its_high_water_independently_of_its_window_map() {
		// The meta sweep forgets on this projection alone, so window entries must never skew it.
		let mut meta: CarryMeta<ByDateTime, i64, i64> = CarryMeta::default();
		let empty_bytes = meta.encode_state().unwrap();
		assert_eq!(
			decode::<CarryMeta<ByDateTime, i64, i64>>(&empty_bytes).unwrap().high_water_order(),
			None,
			"a default CarryMeta has no high water"
		);

		meta.high_water = Some(event_coord_at_millis(99));
		meta.windows.insert(
			event_coord_at_millis(10),
			WindowEntry {
				row: Some(RowNumber(5)),
				span: WindowSpan::new(event_coord_at_millis(10), event_coord_at_millis(20)),
				carry_out: Some(7i64),
				last_output: Some(3i64),
				first_time: at_millis(10),
			},
		);
		let bytes = meta.encode_state().unwrap();
		let projected = decode::<CarryMeta<ByDateTime, i64, i64>>(&bytes).unwrap().high_water_order();
		assert_eq!(projected, Some(order(99)), "the populated window map must not disturb the high water");
	}
}
