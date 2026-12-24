// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::hash_map, hash::Hash, mem};

use reifydb_model::{
	key::typed::{DenseKey, Edge, Key},
	metrics::heap::HeapSize,
};
use reifydb_value::byte_size::ByteSize;
use rustc_hash::FxHashMap;

use crate::cache::{coverage::interval::CoverageSet, range::coverage_intervals::CoverageIntervals};

pub struct CoverageIndex<D, K> {
	sets: FxHashMap<D, CoverageSet<K>>,
	heads: FxHashMap<D, Edge<K>>,
	clock: u64,
	sets_bytes: u64,
}

pub struct CoverageSets<'index, D, K> {
	sets: hash_map::Iter<'index, D, CoverageSet<K>>,
}

impl<D, K> Default for CoverageIndex<D, K> {
	fn default() -> Self {
		Self {
			sets: FxHashMap::default(),
			heads: FxHashMap::default(),
			clock: 0,
			sets_bytes: 0,
		}
	}
}

impl<D: Hash + Eq + Copy, K: DenseKey> CoverageIndex<D, K> {
	pub fn shrink_key(&mut self, dimension: D, key: &K) {
		self.shrink(dimension, |set| set.shrink_key(key));
	}
}

impl<D: Hash + Eq + Copy, K: Key> CoverageIndex<D, K> {
	pub fn shrink_range(&mut self, dimension: D, start: &Edge<K>, end: &Edge<K>) {
		self.shrink(dimension, |set| set.shrink_range(start, end));
	}

	pub fn new() -> Self {
		Self::default()
	}

	pub fn set(&self, dimension: D) -> Option<&CoverageSet<K>> {
		self.sets.get(&dimension)
	}

	pub fn contains(&self, dimension: D, key: &K) -> bool {
		self.sets.get(&dimension).is_some_and(|set| set.contains(key))
	}

	fn dimension_overhead() -> u64 {
		(mem::size_of::<D>() + mem::size_of::<CoverageSet<K>>()) as u64
	}

	pub fn extend(&mut self, dimension: D, start: Edge<K>, end: Edge<K>) {
		self.clock += 1;
		let clock = self.clock;
		let fresh = !self.sets.contains_key(&dimension);
		let set = self.sets.entry(dimension).or_default();
		let before = set.bytes();
		set.extend(start, end);
		set.touch(clock);
		let after = set.bytes();
		self.sets_bytes = self.sets_bytes + after - before;
		if fresh {
			self.sets_bytes += Self::dimension_overhead();
		}
	}

	fn discard_set(&mut self, dimension: D) -> bool {
		let Some(set) = self.sets.remove(&dimension) else {
			return false;
		};
		self.sets_bytes = self.sets_bytes.saturating_sub(set.bytes() + Self::dimension_overhead());
		true
	}

	pub fn enforce_limits(&mut self, dimension: D, intervals_max: CoverageIntervals, bytes_max: ByteSize) -> bool {
		let mut retracted = false;
		if self.sets.get(&dimension).is_some_and(|set| set.len() > intervals_max.intervals()) {
			self.discard_set(dimension);
			retracted = true;
		}
		let bytes_max = bytes_max.as_bytes();
		if self.sets_bytes > bytes_max {
			let target = bytes_max - bytes_max / 10;
			let mut stamps: Vec<(u64, D)> =
				self.sets.iter().map(|(dimension, set)| (set.last_used(), *dimension)).collect();
			stamps.sort_unstable_by_key(|(stamp, _)| *stamp);
			for (_, coldest) in stamps {
				if self.sets_bytes <= target {
					break;
				}
				if self.discard_set(coldest) {
					retracted = true;
				}
			}
		}
		retracted
	}

	pub fn drop_overlapping(&mut self, dimension: D, start: &Edge<K>, end: &Edge<K>) {
		self.shrink(dimension, |set| set.drop_overlapping(start, end));
	}

	pub fn head(&self, dimension: D) -> Option<&Edge<K>> {
		self.heads.get(&dimension)
	}

	pub fn set_head(&mut self, dimension: D, key: Edge<K>) {
		self.heads.insert(dimension, key);
	}

	pub fn remove(&mut self, dimension: D) {
		self.discard_set(dimension);
		self.heads.remove(&dimension);
	}

	pub fn retain(&mut self, keep: impl Fn(&D) -> bool) {
		self.sets.retain(|dimension, _| keep(dimension));
		self.heads.retain(|dimension, _| keep(dimension));
		self.recount();
	}

	fn recount(&mut self) {
		self.sets_bytes = self.sets.values().map(|set| set.bytes() + Self::dimension_overhead()).sum();
	}

	pub fn clear(&mut self) {
		self.sets.clear();
		self.heads.clear();
		self.sets_bytes = 0;
	}

	pub fn bytes(&self) -> u64 {
		let sets: u64 = self
			.sets
			.values()
			.map(|set| (mem::size_of::<D>() + mem::size_of::<CoverageSet<K>>()) as u64 + set.bytes())
			.sum();
		let heads: u64 = self
			.heads
			.values()
			.map(|head| (mem::size_of::<D>() + mem::size_of::<Edge<K>>() + head.heap_size()) as u64)
			.sum();
		sets + heads
	}

	pub fn intervals(&self) -> usize {
		self.sets.values().map(|set| set.len()).sum()
	}

	pub fn iter(&self) -> CoverageSets<'_, D, K> {
		CoverageSets {
			sets: self.sets.iter(),
		}
	}

	fn shrink(&mut self, dimension: D, apply: impl FnOnce(&mut CoverageSet<K>)) {
		let Some(set) = self.sets.get_mut(&dimension) else {
			return;
		};
		let before = set.bytes();
		apply(set);
		let after = set.bytes();
		self.sets_bytes = self.sets_bytes + after - before;
		if set.is_empty() {
			self.discard_set(dimension);
		}
	}
}

impl<'index, D, K> Iterator for CoverageSets<'index, D, K>
where
	D: Copy,
{
	type Item = (D, &'index CoverageSet<K>);

	fn next(&mut self) -> Option<(D, &'index CoverageSet<K>)> {
		self.sets.next().map(|(dimension, set)| (*dimension, set))
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.sets.size_hint()
	}
}

#[cfg(test)]
mod tests;
