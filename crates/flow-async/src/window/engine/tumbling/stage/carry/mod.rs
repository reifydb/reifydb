// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::StateCodec};
use reifydb_core::{internal_err, key::operator::state::group::GroupId, metrics::heap::HeapSize};
use reifydb_macro::operator_state;
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::{CountedAccumulator, WindowAccumulator},
		engine::{
			WindowStateKey,
			tumbling::{
				PendingEmit, TumblingEngine, WindowSlot,
				stage::{Claimed, Fold, FoldBatch, Folded, Stage},
			},
		},
		span::{WindowAnchor, WindowSpan},
	},
};

pub struct Carry<C, O> {
	_pd: PhantomData<fn() -> (C, O)>,
}

impl<C, O> Stage for Carry<C, O>
where
	C: Clone + Debug + StateCodec + HeapSize,
	O: Clone + Debug + StateCodec + HeapSize,
{
	type Extra = CarrySlot<C, O>;
	type Carry = C;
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

#[derive(Debug, Clone)]
pub struct Chain<C> {
	pub high_water: Option<u64>,
	pub immutable_up_to: Option<u64>,
	pub immutable_carry: Option<C>,
	pub starts: Vec<u64>,
}

impl<C> Default for Chain<C> {
	fn default() -> Self {
		Self {
			high_water: None,
			immutable_up_to: None,
			immutable_carry: None,
			starts: Vec::new(),
		}
	}
}

pub struct PairPlan<S: Coord, C> {
	pair: Hash128,
	key: EncodedKey,
	size: S::Span,
	chain: Chain<C>,
	slots: BTreeMap<u64, usize>,
}

pub struct CarryFold<NA, BO, CF> {
	new_accumulator: NA,
	build_output: BO,
	carry_forward: CF,
}

impl<NA, BO, CF> CarryFold<NA, BO, CF> {
	pub fn new(new_accumulator: NA, build_output: BO, carry_forward: CF) -> Self {
		Self {
			new_accumulator,
			build_output,
			carry_forward,
		}
	}
}

impl<G, S, A, C, O, NA, BO, CF> Fold<G, S, A, Carry<C, O>> for CarryFold<NA, BO, CF>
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
	type Plan = BTreeMap<G, PairPlan<S, C>>;

	fn widen(
		&self,
		engine: &TumblingEngine<G, S, A, Carry<C, O>>,
		claimed: Claimed<'_, G, S>,
	) -> Result<Self::Plan, ValueError> {
		let Claimed {
			order,
			resolved,
			slots,
			keys,
		} = claimed;
		let mut plan: Self::Plan = BTreeMap::new();
		for ordered in order {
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
					let chain = engine.home.chain(pair, &resolved.key)?;
					plan.entry(group.clone()).or_insert(PairPlan {
						pair,
						key: resolved.key.clone(),
						size: span.duration(),
						chain,
						slots: BTreeMap::new(),
					})
				}
			};
			pair_plan.slots.insert(start, slot);
		}
		for pair_plan in plan.values_mut() {
			let (Some(&earliest), Some(&newest)) =
				(pair_plan.slots.keys().next(), pair_plan.slots.keys().next_back())
			else {
				continue;
			};
			let listed = &pair_plan.chain.starts;
			let mut wanted: Vec<u64> = listed.iter().copied().filter(|start| *start >= earliest).collect();
			if listed.last().is_none_or(|last| newest > *last) {
				wanted.extend(listed.iter().copied().rfind(|start| *start < earliest));
			}
			for start in wanted {
				if pair_plan.slots.contains_key(&start) {
					continue;
				}
				pair_plan.slots.insert(start, keys.len());
				keys.push(WindowStateKey::new(
					engine.family,
					GroupId::window(pair_plan.pair, start),
					pair_plan.key.clone(),
				));
			}
		}
		Ok(plan)
	}

	fn fold(
		&self,
		engine: &mut TumblingEngine<G, S, A, Carry<C, O>>,
		mut plan: Self::Plan,
		batch: FoldBatch<'_, G, S, A>,
	) -> Result<Folded<G, S, A, CarrySlot<C, O>, O>, ValueError> {
		let FoldBatch {
			mut buckets,
			order,
			resolved,
			slots,
			batch_time,
		} = batch;
		let mut touched: HashMap<usize, WindowSlot<A, CarrySlot<C, O>>> = HashMap::new();
		let mut affected: BTreeMap<G, (u64, Vec<u64>)> = BTreeMap::new();
		for ordered in order {
			let Some(events) = buckets.remove(ordered) else {
				continue;
			};
			let (Some(&slot), Some(resolved)) = (slots.get(ordered), resolved.get(ordered)) else {
				continue;
			};
			let (group, span) = ordered;
			let (Some(start), Some(pair_plan)) = (resolved.group.window_id(), plan.get_mut(group)) else {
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
			let walk = affected.entry(group.clone()).or_insert_with(|| (start, chain.starts.clone()));
			walk.0 = walk.0.min(start);
			if let Err(at) = listed {
				engine.opened.push((group.clone(), *span));
				chain.starts.insert(at, start);
			}
			if chain.high_water.is_none_or(|high_water| start > high_water) {
				chain.high_water = Some(start);
			}
			touched.insert(slot, window);
		}

		let mut walked: Vec<(PendingEmit<G, S, O>, (usize, WindowSlot<A, CarrySlot<C, O>>))> = Vec::new();
		for (group, (earliest, before)) in affected {
			let Some(pair_plan) = plan.remove(&group) else {
				continue;
			};
			let PairPlan {
				pair,
				key,
				size,
				chain,
				slots,
			} = pair_plan;
			let slot_of = |start: u64| -> Result<usize, ValueError> {
				match slots.get(&start) {
					Some(slot) => Ok(*slot),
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
			let mut stored_carry: Option<C> = if before.binary_search(&earliest).is_ok() {
				match touched.get(&slot_of(earliest)?) {
					Some(window) => window.extra.carry_in.clone(),
					None => {
						return internal_err!(
							"the carry walk of group {group:?} starts at window {earliest}, which this 							 batch did not change"
						);
					}
				}
			} else if let Some(next) = before.iter().copied().find(|start| *start > earliest) {
				stored(engine, next)?.extra.carry_in
			} else if let Some(previous) = before.iter().copied().rfind(|start| *start < earliest) {
				stored(engine, previous)?.extra.carry_out
			} else {
				chain.immutable_carry.clone()
			};
			let mut running = stored_carry.clone();

			for start in chain.starts.iter().copied().filter(|start| *start >= earliest) {
				let slot = slot_of(start)?;
				let fresh = touched.remove(&slot);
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
			engine.home.set_chain(pair, &key, chain)?;
		}

		let rank: HashMap<&(G, WindowSpan<S>), usize> =
			order.iter().enumerate().map(|(index, window)| (window, index)).collect();
		walked.sort_by_key(|(emit, _)| {
			rank.get(&(emit.group.clone(), emit.span)).copied().unwrap_or(usize::MAX)
		});
		let (pending, held) = walked.into_iter().unzip();
		Ok(Folded {
			pending,
			held,
		})
	}
}

#[cfg(test)]
mod tests;
