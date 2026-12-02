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
	row::operator::state::{OperatorState, StateCodec},
};
use reifydb_core::{
	internal_err,
	key::operator::{
		keyspace::due::{TumblingSeal, TumblingSealSuffix},
		state::{GroupStateKey, OperatorStateKey, group::GroupId},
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
	operator::state::due::{DueIndex, tumbling_seal_key},
	window::{
		accumulator::WindowAccumulator,
		engine::{KeyspaceFamily, MetaSweep, SealOrder, config::TumblingCarryConfig},
		span::{SlotSpan, WindowAnchor, WindowSpan},
	},
};

mod apply;
mod seal;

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
}

#[cfg(test)]
mod tests;
