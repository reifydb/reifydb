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
	key::operator::{keyspace::due::TumblingSeal, state::group::GroupId},
	metrics::heap::HeapSize,
	state::timer::StateStore,
};
use reifydb_macro::operator_state;
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	operator::state::due::DueIndex,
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
	seals: bool,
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
			seals: config.seals(),
			_pd: PhantomData,
		}
	}
}

#[cfg(test)]
mod tests;
