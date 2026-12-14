// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	fmt::Debug,
	hash::Hash,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::operator::state::{OperatorState, StateCodec, encode},
};
use reifydb_core::{
	internal_err, key::operator::state::group::GroupId, metrics::heap::HeapSize, state::timer::StateStore,
};
use reifydb_value::{error::ValueError, util::hash::Hash128, value::row_number::RowNumber};

use crate::{
	operator::state_access::batch,
	window::{
		accumulator::{CountedAccumulator, WindowAccumulator},
		engine::{
			EmitKind, MetaKey, WindowResult, WindowStateKey, group_hash, meta_key_for,
			tumbling::{TumblingBuckets, opened_index_rows},
			tumbling_carry::{
				CarryMeta, MetaLoaded, PendingCarry, SlotResolved, TumblingCarryEngine, WindowEntry,
			},
		},
		span::{WindowAnchor, WindowSpan},
	},
};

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
		let owner_of: HashMap<G, Hash128> = groups.iter().cloned().zip(owners.iter().copied()).collect();
		let slot_resolved = self.resolve_survivor_rows(&buckets, &meta_loaded, &owner_of, &row_key)?;
		let (keys, slot_of) = self.session_keys(&buckets, &slot_resolved, &meta_loaded, &owner_of, &row_key);
		let mut windows = batch::<_, CountedAccumulator<Accumulator>>(store, &keys)?;

		let mut earliest_affected: BTreeMap<G, S> = BTreeMap::new();
		let mut touched: HashMap<usize, CountedAccumulator<Accumulator>> = HashMap::new();
		let mut opened: Vec<(u64, GroupId)> = Vec::new();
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

			if !entry.windows.contains_key(&span.start) {
				opened.push((span.start.to_order(), keys[slot].group));
				entry.windows.insert(
					span.start,
					WindowEntry {
						row: None,
						span,
						carry_out: None,
						last_output: None,
						first_time: span.start.as_time().unwrap_or(batch_time),
					},
				);
			}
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
			for window in starts {
				let slot = *slot_of
					.get(&(group.clone(), window))
					.expect("an emitted window is in the session");
				let slot_group = keys[slot].group;
				let w = meta.windows.get_mut(&window).expect("window entry present");
				let span = w.span;
				if w.last_output.is_none() && !touched.contains_key(&slot) {
					w.carry_out = prev_carry.clone();
					continue;
				}
				let read;
				let accumulator: Option<&CountedAccumulator<Accumulator>> = match touched.get(&slot) {
					Some(accumulator) => Some(accumulator),
					None => {
						read = windows.value(slot)?;
						read.as_ref()
					}
				};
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
						if w.row.is_none() {
							w.first_time = span.start.as_time().unwrap_or(batch_time);
						}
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
						let w = meta.windows.get_mut(&window).expect("window entry present");
						let withdrawn =
							w.last_output.take().map(|prev| (prev, w.first_time, w.row));
						w.row = None;
						w.carry_out = prev_carry.clone();
						if let Some((prev, first_time, row)) = withdrawn {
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
					}
				}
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
		for (slot, group) in groups.iter().enumerate() {
			let meta = meta_loaded.get(group).expect("every bucket group has meta");
			metas.set(slot, meta)?;
		}
		metas.commit(store)?;
		if self.seals
			&& let Some(first) = opened.iter().map(|(start, _)| *start).min()
		{
			self.earliest =
				self.earliest.map(|known| Some(known.map_or(first, |earliest| earliest.min(first))));
			self.seal.set(store, opened_index_rows(&opened))?;
		}
		Ok(results)
	}

	fn session_keys<K>(
		&self,
		buckets: &TumblingBuckets<G, S, Accumulator::Contributions>,
		slot_resolved: &SlotResolved,
		meta_loaded: &MetaLoaded<G, S, Carry, Output>,
		owner_of: &HashMap<G, Hash128>,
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
					let id = GroupId::window(owner_of[&group], start.to_order());
					keys.push(WindowStateKey::new(self.family, id, slot_key));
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
		owner_of: &HashMap<G, Hash128>,
		row_key: &K,
	) -> Result<SlotResolved, ValueError>
	where
		K: Fn(&G, S) -> EncodedKey,
	{
		let mut survivor_keys: Vec<(GroupId, EncodedKey)> = Vec::new();
		let mut slot_survives: Vec<bool> = Vec::with_capacity(buckets.len());
		for (group, span) in buckets.keys() {
			let meta = meta_loaded.get(group);
			let past_immutable = matches!(meta.and_then(|m| m.immutable_up_to), Some(s) if span.start <= s);
			let survives = !past_immutable;
			slot_survives.push(survives);
			if survives {
				let id = GroupId::window(owner_of[group], span.start.to_order());
				survivor_keys.push((id, row_key(group, span.start)));
			}
		}
		let mut resolved_rows = survivor_keys.into_iter();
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
