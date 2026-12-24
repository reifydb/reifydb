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
pub struct ImmutableMax<S: Slot, V: Ord> {
	base: ImmutableBase<S, V>,
	immutable: Option<V>,
}

impl<S: Slot, V: Ord> Default for ImmutableMax<S, V> {
	fn default() -> Self {
		Self {
			base: ImmutableBase::default(),
			immutable: None,
		}
	}
}

impl<S: Slot, V: Ord + Clone> ImmutableMax<S, V> {
	pub fn immutable(immutable: SlotSpan<S>) -> Self {
		Self::maybe_immutable(Some(immutable))
	}

	pub fn maybe_immutable(immutable: Option<SlotSpan<S>>) -> Self {
		Self {
			base: ImmutableBase::maybe_immutable(immutable),
			immutable: None,
		}
	}

	pub fn max(&self) -> Option<V> {
		let tail_max = self.base.tail().values().max().cloned();
		match (self.immutable.clone(), tail_max) {
			(Some(s), Some(t)) => Some(s.max(t)),
			(Some(s), None) => Some(s),
			(None, Some(t)) => Some(t),
			(None, None) => None,
		}
	}

	fn fold(&mut self, v: V) {
		self.immutable = Some(match self.immutable.take() {
			Some(s) => s.max(v),
			None => v,
		});
	}
}

impl<S, V> MergeAccumulator for ImmutableMax<S, V>
where
	S: Slot + Hash,
	V: Ord + Clone + Debug,
	ImmutableMax<S, V>: OperatorState + StateCodec + HeapSize,
{
	fn merge(&mut self, other: &Self) {
		if let Some(s) = other.immutable.clone() {
			self.fold(s);
		}
		for (_, aged) in self.base.absorb(&other.base, |mine, theirs| mine.clone().max(theirs.clone())) {
			self.fold(aged);
		}
	}

	fn compacts(&self) -> bool {
		self.base.immutable().is_some()
	}
}

impl<S, V> WindowAccumulator for ImmutableMax<S, V>
where
	S: Slot + Hash,
	V: Ord + Clone + Debug,
	ImmutableMax<S, V>: OperatorState + StateCodec + HeapSize,
{
	type Contributions = Vec<(S, V)>;
	type Output = V;

	fn add(&mut self, contributions: &[(S, V)]) {
		for contribution in contributions {
			for (_, v) in self.base.push(contribution.0, contribution.1.clone()) {
				self.immutable = Some(match self.immutable.take() {
					Some(s) => s.max(v),
					None => v,
				});
			}
		}
	}

	fn remove(&mut self, contributions: &[(S, V)]) {
		for contribution in contributions {
			self.base.remove(&contribution.0);
		}
	}

	fn finalize(&self) -> Option<V> {
		self.max()
	}
}

impl<S: Slot, V: Ord + Clone> TailShare<S::Coord> for ImmutableMax<S, V> {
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

impl<S: Slot + HeapSize, V: Ord + HeapSize> HeapSize for ImmutableMax<S, V> {
	fn heap_size(&self) -> usize {
		self.base.heap_size() + self.immutable.heap_size()
	}
}

#[cfg(test)]
mod tests;
