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
			EmitKind, KeyspaceFamily, MetaFate, MetaKey, MetaSweep, SealOrder, WindowResult,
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
			let due: Vec<(GroupStateKey, CarryDue)> = self.seal.due(store, below, usize::MAX)?;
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
mod tests;
