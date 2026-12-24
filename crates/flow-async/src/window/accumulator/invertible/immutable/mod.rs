// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, fmt::Debug, mem};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

use crate::{
	operator::state::seal::coord::Coord,
	window::accumulator::{MergeAccumulator, TailShare, WindowAccumulator},
};

pub trait Summary<K, V> {
	fn push(&mut self, key: &K, value: &V);

	fn append(&mut self, newer: &Self);

	fn is_empty(&self) -> bool;
}

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct ImmutableAccumulator<K: Ord, V, S> {
	open: BTreeMap<K, V>,
	immutable: S,
}

impl<K: Ord, V, S> ImmutableAccumulator<K, V, S> {
	pub fn new(immutable: S) -> Self {
		Self {
			open: BTreeMap::new(),
			immutable,
		}
	}
}

impl<K: Ord, V, S: Default> Default for ImmutableAccumulator<K, V, S> {
	fn default() -> Self {
		Self::new(S::default())
	}
}

impl<K: Ord, V, S: Summary<K, V>> ImmutableAccumulator<K, V, S> {
	fn fold_open(&mut self) {
		for (key, value) in mem::take(&mut self.open) {
			self.immutable.push(&key, &value);
		}
	}
}

impl<K, V, S> WindowAccumulator for ImmutableAccumulator<K, V, S>
where
	K: Ord + Clone + Debug,
	V: Clone + Debug + PartialEq,
	S: Summary<K, V> + Clone + Debug + PartialEq + Default,
	ImmutableAccumulator<K, V, S>: OperatorState + StateCodec + HeapSize,
{
	type Contributions = Vec<(K, V)>;
	type Output = S;

	fn add(&mut self, contributions: &[(K, V)]) {
		for (key, value) in contributions {
			self.open.insert(key.clone(), value.clone());
		}
	}

	fn remove(&mut self, contributions: &[(K, V)]) {
		for (key, value) in contributions {
			if self.open.get(key) == Some(value) {
				self.open.remove(key);
			}
		}
	}

	fn finalize(&self) -> Option<S> {
		if self.open.is_empty() && self.immutable.is_empty() {
			return None;
		}
		let mut summary = self.immutable.clone();
		for (key, value) in &self.open {
			summary.push(key, value);
		}
		Some(summary)
	}
}

impl<C: Coord, K: Ord, V, S> TailShare<C> for ImmutableAccumulator<K, V, S> {}

impl<K, V, S> MergeAccumulator for ImmutableAccumulator<K, V, S>
where
	K: Ord + Clone + Debug,
	V: Clone + Debug + PartialEq,
	S: Summary<K, V> + Clone + Debug + PartialEq + Default,
	ImmutableAccumulator<K, V, S>: OperatorState + StateCodec + HeapSize,
{
	fn merge(&mut self, other: &Self) {
		self.fold_open();
		self.immutable.append(&other.immutable);
		for (key, value) in &other.open {
			self.immutable.push(key, value);
		}
	}

	fn compact(&mut self) {
		self.fold_open();
	}
}

impl<K: Ord + HeapSize, V: HeapSize, S: HeapSize> HeapSize for ImmutableAccumulator<K, V, S> {
	fn heap_size(&self) -> usize {
		self.open.heap_size() + self.immutable.heap_size()
	}
}

#[cfg(test)]
mod tests;
