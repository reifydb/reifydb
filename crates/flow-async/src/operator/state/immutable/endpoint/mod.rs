// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

use super::base::ImmutableBase;
use crate::window::{
	accumulator::{MergeAccumulator, TailShare, WindowAccumulator},
	span::{Slot, SlotSpan},
};

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct ImmutableEndpoint<S: Slot, V> {
	base: ImmutableBase<S, V>,
	immutable_open: Option<(S, V)>,
	immutable_close: Option<(S, V)>,
}

impl<S: Slot, V> Default for ImmutableEndpoint<S, V> {
	fn default() -> Self {
		Self {
			base: ImmutableBase::default(),
			immutable_open: None,
			immutable_close: None,
		}
	}
}

impl<S: Slot, V: Clone> ImmutableEndpoint<S, V> {
	pub fn immutable(immutable: SlotSpan<S>) -> Self {
		Self::maybe_immutable(Some(immutable))
	}

	pub fn maybe_immutable(immutable: Option<SlotSpan<S>>) -> Self {
		Self {
			base: ImmutableBase::maybe_immutable(immutable),
			immutable_open: None,
			immutable_close: None,
		}
	}

	pub fn open(&self) -> Option<&V> {
		match &self.immutable_open {
			Some((_, v)) => Some(v),
			None => self.base.tail().values().next(),
		}
	}

	pub fn close(&self) -> Option<&V> {
		match self.base.tail().values().next_back() {
			Some(v) => Some(v),
			None => self.immutable_close.as_ref().map(|(_, v)| v),
		}
	}

	pub fn fold_immutable_tail(&mut self) {
		for (c, v) in self.base.drain_tail() {
			self.fold(c, v);
		}
	}

	fn fold(&mut self, c: S, v: V) {
		self.immutable_open = Some(match self.immutable_open.take() {
			Some((sc, sv)) if sc <= c => (sc, sv),
			_ => (c, v.clone()),
		});
		self.immutable_close = Some(match self.immutable_close.take() {
			Some((sc, sv)) if sc >= c => (sc, sv),
			_ => (c, v),
		});
	}
}

impl<S, V> MergeAccumulator for ImmutableEndpoint<S, V>
where
	S: Slot + Hash,
	V: Clone + Debug + PartialEq,
	ImmutableEndpoint<S, V>: OperatorState + StateCodec + HeapSize,
{
	fn merge(&mut self, other: &Self) {
		if let Some((c, v)) = other.immutable_open.clone() {
			self.fold(c, v);
		}
		if let Some((c, v)) = other.immutable_close.clone() {
			self.fold(c, v);
		}
		for (c, v) in self.base.absorb(&other.base, |_mine, theirs| theirs.clone()) {
			self.fold(c, v);
		}
	}
}

impl<S, V> WindowAccumulator for ImmutableEndpoint<S, V>
where
	S: Slot + Hash,
	V: Clone + Debug + PartialEq,
	ImmutableEndpoint<S, V>: OperatorState + StateCodec + HeapSize,
{
	type Contributions = Vec<(S, V)>;
	type Output = (V, V);

	fn add(&mut self, contributions: &[(S, V)]) {
		for contribution in contributions {
			for (c, v) in self.base.push(contribution.0, contribution.1.clone()) {
				self.fold(c, v);
			}
		}
	}

	fn remove(&mut self, contributions: &[(S, V)]) {
		for contribution in contributions {
			self.base.remove(&contribution.0);
		}
	}

	fn finalize(&self) -> Option<(V, V)> {
		match (self.open(), self.close()) {
			(Some(o), Some(c)) => Some((o.clone(), c.clone())),
			_ => None,
		}
	}
}

impl<S: Slot, V: Clone + PartialEq> TailShare<S::Coord> for ImmutableEndpoint<S, V> {
	fn tail_fits(&self, donor: &Self, start: S::Coord) -> bool {
		self.base.tail_fits(&donor.base, start)
	}

	fn clear_tail(&mut self) {
		self.base.clear_tail();
	}

	fn borrow_tail(&mut self, donor: &Self, start: S::Coord) {
		self.base.borrow_tail(&donor.base, start);
	}
}

impl<S: Slot + HeapSize, V: HeapSize> HeapSize for ImmutableEndpoint<S, V> {
	fn heap_size(&self) -> usize {
		self.base.heap_size() + self.immutable_open.heap_size() + self.immutable_close.heap_size()
	}
}

#[cfg(test)]
mod tests;
