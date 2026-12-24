// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
};

use reifydb_codec::row::operator::state::StateCodec;
use reifydb_macro::operator_state;
use reifydb_model::{internal_err, key::operator::state::group::GroupId, metrics::heap::HeapSize};
use reifydb_value::error::ValueError;

use crate::{
	accumulator::{CountedAccumulator, WindowAccumulator},
	engine::{
		WindowStateKey,
		tumbling::{
			PendingEmit, TumblingEngine, WindowSlot,
			stage::{
				Claimed, Fold, FoldBatch, Folded,
				carry::plan::{CarryPlan, PairPlan, put_slot, slot_at},
			},
		},
	},
	span::{WindowAnchor, WindowSpan},
};

pub struct Carry<C, O> {
	_pd: PhantomData<fn() -> (C, O)>,
}

#[operator_state]
#[derive(Debug, Clone)]
pub struct CarrySlot<C, O> {
	pub carry_in: Option<C>,
	pub carry_out: Option<C>,
	pub last_output: Option<O>,
}

impl<C, O> Default for CarrySlot<C, O> {
	fn default() -> Self {
		Self {
			carry_in: None,
			carry_out: None,
			last_output: None,
		}
	}
}

impl<C: HeapSize, O: HeapSize> HeapSize for CarrySlot<C, O> {
	fn heap_size(&self) -> usize {
		self.carry_in.heap_size() + self.carry_out.heap_size() + self.last_output.heap_size()
	}
}

pub struct CarryFold<NA, BO, CF, I> {
	new_accumulator: NA,
	build_output: BO,
	carry_forward: CF,
	immutable: Option<I>,
}

impl<NA, BO, CF, I> CarryFold<NA, BO, CF, I> {
	pub fn new(new_accumulator: NA, build_output: BO, carry_forward: CF) -> Self {
		Self {
			new_accumulator,
			build_output,
			carry_forward,
			immutable: None,
		}
	}

	pub fn immutable(mut self, immutable: Option<I>) -> Self {
		self.immutable = immutable;
		self
	}
}

impl<G, S, A, C, O, NA, BO, CF> Fold<G, S, A, Carry<C, O>> for CarryFold<NA, BO, CF, S::Span>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	A: WindowAccumulator,
	C: Clone + Debug + StateCodec + HeapSize,
	O: Clone + Debug + StateCodec + HeapSize,
	NA: Fn() -> A,
	BO: Fn(&G, WindowSpan<S>, &A::Output, Option<&C>) -> Option<O>,
	CF: Fn(&A::Output, Option<&C>) -> Option<C>,
{
	type Output = O;
	type Plan = CarryPlan<G, S, C>;

	fn widen(
		&self,
		engine: &mut TumblingEngine<G, S, A, Carry<C, O>>,
		claimed: Claimed<'_, G, S>,
	) -> Result<Self::Plan, ValueError> {
		let Claimed {
			order,
			resolved,
			slots,
			keys,
		} = claimed;
		let mut plan: BTreeMap<G, PairPlan<S, C>> = BTreeMap::new();
		let mut claims: Vec<Option<(usize, u64)>> = vec![None; order.len()];
		for (index, ordered) in order.iter().enumerate() {
			let (Some(&slot), Some(resolved)) = (slots.get(ordered), resolved.get(ordered)) else {
				continue;
			};
			let (group, span) = ordered;
			let Some(start) = resolved.group.window_id() else {
				return internal_err!(
					"a carry window of group {:?} resolved to slot group {}, which names no window",
					group,
					resolved.group
				);
			};
			let pair = resolved.group.partition();
			let pair_plan = match plan.get_mut(group) {
				Some(known) => known,
				None => {
					let (held, chain) = engine.home.chain(pair, &resolved.key)?;
					plan.entry(group.clone()).or_insert(PairPlan {
						pair,
						key: resolved.key.clone(),
						size: span.duration(),
						chain,
						slots: Vec::new(),
						before: None,
						held,
						earliest: None,
						added: Vec::new(),
					})
				}
			};
			put_slot(&mut pair_plan.slots, start, slot);
			claims[index] = Some((slot, start));
		}
		for pair_plan in plan.values_mut() {
			let (Some(&(earliest, _)), Some(&(newest, _))) =
				(pair_plan.slots.first(), pair_plan.slots.last())
			else {
				continue;
			};
			let listed = &pair_plan.chain.starts;
			if self.immutable.is_none()
				&& listed.last().is_some_and(|last| newest <= *last)
				&& listed
					.iter()
					.all(|start| *start < earliest || slot_at(&pair_plan.slots, *start).is_some())
			{
				continue;
			}
			let mut wanted: Vec<u64> = listed.iter().copied().filter(|start| *start >= earliest).collect();
			if listed.last().is_none_or(|last| newest > *last)
				&& let Some(before) = listed.iter().copied().rfind(|start| *start < earliest)
			{
				match engine.home.held(pair_plan.held, before)? {
					Some(window) => pair_plan.before = Some((before, window.extra.carry_out)),
					None => wanted.push(before),
				}
			}
			if let Some(immutable) = self.immutable {
				let high_water = S::from_order(
					pair_plan.chain.high_water.map_or(newest, |known| known.max(newest)),
				);
				let known: BTreeSet<u64> = listed
					.iter()
					.copied()
					.chain(pair_plan.slots.iter().map(|(start, _)| *start))
					.collect();
				wanted.extend(known
					.into_iter()
					.take_while(|start| high_water.span_since(S::from_order(*start)) > immutable));
			}
			for start in wanted {
				if slot_at(&pair_plan.slots, start).is_some() {
					continue;
				}
				put_slot(&mut pair_plan.slots, start, keys.len());
				keys.push(WindowStateKey::new(
					engine.family,
					GroupId::window(pair_plan.pair, start),
					pair_plan.key.clone(),
				));
			}
		}
		Ok(CarryPlan {
			pairs: plan,
			claims,
		})
	}

	fn fold(
		&self,
		engine: &mut TumblingEngine<G, S, A, Carry<C, O>>,
		plan: Self::Plan,
		batch: FoldBatch<'_, G, S, A>,
	) -> Result<Folded<G, S, A, CarrySlot<C, O>, O>, ValueError> {
		let FoldBatch {
			store,
			mut buckets,
			order,
			resolved: _,
			slots,
			batch_time,
		} = batch;
		let CarryPlan {
			pairs: mut plan,
			claims,
		} = plan;
		let place = store.batch_place();
		if let Some(immutable) = self.immutable {
			for pair_plan in plan.values_mut() {
				if engine.carried_in_change.contains(&pair_plan.pair) {
					continue;
				}
				if place.more {
					engine.carried_in_change.insert(pair_plan.pair);
				}
				let settled = pair_plan.chain.settled::<S>(immutable);
				if let Some(last) = settled.checked_sub(1) {
					pair_plan.chain.immutable_up_to = Some(pair_plan.chain.starts[last]);
					engine.home.set_chain(pair_plan.held, pair_plan.chain.clone())?;
				}
			}
		}
		let mut touched: Vec<Option<WindowSlot<A, CarrySlot<C, O>>>> = Vec::new();
		touched.resize_with(slots.len(), || None);
		let mut rank_of: Vec<usize> = vec![usize::MAX; slots.len()];
		let mut walks = 0usize;
		for (index, ordered) in order.iter().enumerate() {
			let Some(events) = buckets.remove(ordered) else {
				continue;
			};
			let Some(&Some((slot, start))) = claims.get(index) else {
				continue;
			};
			if slot >= rank_of.len() {
				rank_of.resize(slot + 1, usize::MAX);
			}
			rank_of[slot] = index;
			let (group, span) = ordered;
			let Some(pair_plan) = plan.get_mut(group) else {
				continue;
			};
			let chain = &mut pair_plan.chain;
			if chain.immutable_up_to.is_some_and(|up_to| start <= up_to) {
				continue;
			}
			let loaded = engine.home.load(slot)?;
			let listed = chain.starts.binary_search(&start);
			let mut window = match (loaded, listed) {
				(Some(window), Ok(_)) => window,
				(None, Err(_)) => WindowSlot {
					row: None,
					first_time: span.start.as_time().unwrap_or(batch_time),
					acc: CountedAccumulator::new((self.new_accumulator)()),
					extra: CarrySlot::default(),
				},
				(Some(_), Err(_)) => {
					return internal_err!(
						"window {start} of group {group:?} holds a row its carry chain does not list, \
						 so no later window carries its value"
					);
				}
				(None, Ok(_)) => {
					return internal_err!(
						"the carry chain of group {group:?} lists window {start}, whose row is missing"
					);
				}
			};
			let applied = window.acc.apply(&events);
			engine.dropped_retractions += applied.dropped;
			if !applied.touched {
				continue;
			}
			match pair_plan.earliest {
				Some(known) => pair_plan.earliest = Some(known.min(start)),
				None => {
					pair_plan.earliest = Some(start);
					walks += 1;
				}
			}
			if let Err(at) = listed {
				engine.opened.push((group.clone(), *span));
				chain.starts.insert(at, start);
				pair_plan.added.push(start);
			}
			if chain.high_water.is_none_or(|high_water| start > high_water) {
				chain.high_water = Some(start);
			}
			if slot >= touched.len() {
				touched.resize_with(slot + 1, || None);
			}
			touched[slot] = Some(window);
		}

		let keeps_carries = self.immutable.is_some();
		let mut walked: Vec<(PendingEmit<G, S, O>, (usize, WindowSlot<A, CarrySlot<C, O>>))> =
			Vec::with_capacity(walks);
		let mut dropped: Vec<usize> = Vec::new();
		for (group, pair_plan) in plan {
			let PairPlan {
				pair,
				key: _,
				size,
				mut chain,
				slots,
				before: held_before,
				held,
				earliest,
				added,
			} = pair_plan;
			let Some(earliest) = earliest else {
				continue;
			};
			let slot_of = |start: u64| -> Result<usize, ValueError> {
				match slot_at(&slots, start) {
					Some(slot) => Ok(slot),
					None => internal_err!(
						"window {start} of group {group:?} is on the carry chain but was left out of the \
						 slot batch"
					),
				}
			};
			let stored = |engine: &TumblingEngine<G, S, A, Carry<C, O>>,
			              start: u64|
			 -> Result<WindowSlot<A, CarrySlot<C, O>>, ValueError> {
				match engine.home.load(slot_of(start)?)? {
					Some(window) => Ok(window),
					None => internal_err!(
						"the carry chain of group {group:?} lists window {start}, whose row is missing"
					),
				}
			};
			let was_listed = |start: &u64| !added.contains(start);
			let mut stored_carry: Option<C> = if chain.starts.binary_search(&earliest).is_ok()
				&& was_listed(&earliest)
			{
				match touched.get(slot_of(earliest)?).and_then(Option::as_ref) {
					Some(window) => window.extra.carry_in.clone(),
					None => {
						return internal_err!(
							"the carry walk of group {group:?} starts at window {earliest}, which this batch did not change"
						);
					}
				}
			} else if let Some(next) =
				chain.starts.iter().copied().find(|start| *start > earliest && was_listed(start))
			{
				stored(engine, next)?.extra.carry_in
			} else if let Some(previous) =
				chain.starts.iter().copied().rfind(|start| *start < earliest && was_listed(start))
			{
				match held_before {
					Some((held, carry_out)) if held == previous => carry_out,
					_ => stored(engine, previous)?.extra.carry_out,
				}
			} else {
				chain.immutable_carry.clone()
			};
			let mut running = stored_carry.clone();

			let mut carries: Vec<(u64, Option<C>)> = Vec::new();
			for at in 0..chain.starts.len() {
				let start = chain.starts[at];
				if start < earliest {
					continue;
				}
				let slot = slot_of(start)?;
				let fresh = touched.get_mut(slot).and_then(Option::take);
				let was_touched = fresh.is_some();
				let mut window = match fresh {
					Some(window) => window,
					None => stored(engine, start)?,
				};
				let from = S::from_order(start);
				let span = WindowSpan {
					start: from,
					end: from.add_span(size),
				};
				window.extra.carry_in = stored_carry;
				if window.extra.last_output.is_none() && !was_touched {
					window.extra.carry_out = running.clone();
					stored_carry = window.extra.carry_out.clone();
					if keeps_carries {
						carries.push((start, stored_carry.clone()));
					}
					engine.home.store(slot, &window)?;
					continue;
				}
				let emitted = window.acc.finalize().and_then(|value| {
					(self.build_output)(&group, span, &value, running.as_ref())
						.map(|out| (value, out))
				});
				match emitted {
					Some((value, out)) => {
						let carried = (self.carry_forward)(&value, running.as_ref());
						window.extra.carry_out = carried.clone();
						let prior = window.extra.last_output.replace(out.clone());
						if carried.is_some() {
							running = carried;
						}
						stored_carry = window.extra.carry_out.clone();
						if keeps_carries {
							carries.push((start, stored_carry.clone()));
						}
						walked.push((
							PendingEmit {
								group_id: GroupId::window(pair, start),
								group: group.clone(),
								span,
								value: out,
								prior,
								withdraw: false,
							},
							(slot, window),
						));
					}
					None => {
						let withdrawn = window.extra.last_output.take();
						window.extra.carry_out = running.clone();
						stored_carry = window.extra.carry_out.clone();
						if keeps_carries {
							carries.push((start, stored_carry.clone()));
						}
						match withdrawn {
							Some(previous) => walked.push((
								PendingEmit {
									group_id: GroupId::window(pair, start),
									group: group.clone(),
									span,
									value: previous,
									prior: None,
									withdraw: true,
								},
								(slot, window),
							)),
							None => engine.home.store(slot, &window)?,
						}
					}
				}
			}
			if let Some(immutable) = self.immutable
				&& !place.more
			{
				let folded = chain.settled::<S>(immutable);
				for start in chain.starts.drain(..folded) {
					chain.immutable_carry =
						match carries.iter().position(|(known, _)| *known == start) {
							Some(at) => carries.swap_remove(at).1,
							None => stored(engine, start)?.extra.carry_out,
						};
					chain.immutable_up_to = Some(start);
					dropped.push(slot_of(start)?);
				}
			}
			engine.home.set_chain(held, chain)?;
		}

		let mut rank: Option<HashMap<&(G, WindowSpan<S>), usize>> = None;
		walked.sort_by_cached_key(|(emit, (slot, _))| {
			if let Some(&index) = rank_of.get(*slot)
				&& let Some((group, span)) = order.get(index)
				&& *group == emit.group && *span == emit.span
			{
				return index;
			}
			rank.get_or_insert_with(|| {
				order.iter().enumerate().map(|(index, window)| (window, index)).collect()
			})
			.get(&(emit.group.clone(), emit.span))
			.copied()
			.unwrap_or(usize::MAX)
		});
		let (pending, held) = walked.into_iter().unzip();
		Ok(Folded {
			pending,
			held,
			dropped,
		})
	}
}

pub mod chain;
pub mod header;
pub mod plan;
#[cfg(test)]
pub(crate) mod tests;
