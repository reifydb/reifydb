// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, fmt::Debug};

use reifydb_codec::row::operator::state::{OperatorState, StateCodec};
use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

use crate::{
	operator::state::seal::coord::Coord,
	window::accumulator::{MergeAccumulator, TailShare, WindowAccumulator},
};

#[operator_state]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryMap<K: Ord, V> {
	entries: BTreeMap<K, V>,
}

impl<K: Ord, V> Default for EntryMap<K, V> {
	fn default() -> Self {
		Self {
			entries: BTreeMap::new(),
		}
	}
}

impl<K: Ord, V> EntryMap<K, V> {
	pub fn insert(&mut self, key: K, value: V) {
		self.entries.insert(key, value);
	}

	pub fn remove(&mut self, key: &K) {
		self.entries.remove(key);
	}

	pub fn entries(&self) -> &BTreeMap<K, V> {
		&self.entries
	}

	pub fn is_empty(&self) -> bool {
		self.entries.is_empty()
	}

	pub fn len(&self) -> usize {
		self.entries.len()
	}
}

impl<K: Ord + HeapSize, V: HeapSize> HeapSize for EntryMap<K, V> {
	fn heap_size(&self) -> usize {
		self.entries.heap_size()
	}
}

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct EntryMapAccumulator<K: Ord, V> {
	map: EntryMap<K, V>,
}

impl<K: Ord, V> Default for EntryMapAccumulator<K, V> {
	fn default() -> Self {
		Self {
			map: EntryMap::default(),
		}
	}
}

impl<K, V> WindowAccumulator for EntryMapAccumulator<K, V>
where
	K: Ord + Clone + Debug,
	V: Clone + Debug + PartialEq,
	EntryMapAccumulator<K, V>: OperatorState + StateCodec + HeapSize,
{
	type Contributions = Vec<(K, V)>;
	type Output = BTreeMap<K, V>;

	fn add(&mut self, contributions: &[(K, V)]) {
		for (key, value) in contributions {
			self.map.insert(key.clone(), value.clone());
		}
	}

	fn remove(&mut self, contributions: &[(K, V)]) {
		for (key, value) in contributions {
			if self.map.entries().get(key) == Some(value) {
				self.map.remove(key);
			}
		}
	}

	fn finalize(&self) -> Option<BTreeMap<K, V>> {
		(!self.map.is_empty()).then(|| self.map.entries().clone())
	}

	fn rows(&self) -> Option<u64> {
		Some(self.map.len() as u64)
	}
}

impl<C: Coord, K: Ord, V> TailShare<C> for EntryMapAccumulator<K, V> {}

impl<K, V> MergeAccumulator for EntryMapAccumulator<K, V>
where
	K: Ord + Clone + Debug,
	V: Clone + Debug + PartialEq,
	EntryMapAccumulator<K, V>: OperatorState + StateCodec + HeapSize,
{
	fn merge(&mut self, other: &Self) {
		for (key, value) in other.map.entries() {
			self.map.insert(key.clone(), value.clone());
		}
	}

	fn compacts(&self) -> bool {
		false
	}
}

impl<K: Ord + HeapSize, V: HeapSize> HeapSize for EntryMapAccumulator<K, V> {
	fn heap_size(&self) -> usize {
		self.map.heap_size()
	}
}

#[cfg(test)]
mod tests;
