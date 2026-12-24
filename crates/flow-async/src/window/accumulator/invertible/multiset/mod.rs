// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

#[operator_state]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Multiset<V: Ord> {
	counts: BTreeMap<V, u64>,
	total: u64,
}

impl<V: Ord> Default for Multiset<V> {
	fn default() -> Self {
		Self {
			counts: BTreeMap::new(),
			total: 0,
		}
	}
}

impl<V: Ord + Clone> Multiset<V> {
	pub fn add(&mut self, value: V) {
		*self.counts.entry(value).or_insert(0) += 1;
		self.total += 1;
	}

	pub fn remove(&mut self, value: &V) {
		let Some(count) = self.counts.get_mut(value) else {
			#[cfg(reifydb_assertions)]
			panic!("Multiset::remove of absent value");
			#[cfg(not(reifydb_assertions))]
			return;
		};
		*count -= 1;
		self.total -= 1;
		if *count == 0 {
			self.counts.remove(value);
		}
	}

	pub fn merge(&mut self, other: &Self) {
		for (value, count) in &other.counts {
			*self.counts.entry(value.clone()).or_insert(0) += count;
			self.total += count;
		}
	}

	pub fn unmerge(&mut self, other: &Self) {
		for (value, count) in &other.counts {
			let Some(current) = self.counts.get_mut(value) else {
				#[cfg(reifydb_assertions)]
				panic!("Multiset::unmerge of absent value");
				#[cfg(not(reifydb_assertions))]
				continue;
			};
			let dec = (*count).min(*current);
			*current -= dec;
			self.total -= dec;
			if *current == 0 {
				self.counts.remove(value);
			}
		}
	}

	pub fn keep_min(&mut self) {
		if let Some(min) = self.counts.keys().next().cloned() {
			*self = Self::default();
			self.add(min);
		}
	}

	pub fn keep_max(&mut self) {
		if let Some(max) = self.counts.keys().next_back().cloned() {
			*self = Self::default();
			self.add(max);
		}
	}

	pub fn min(&self) -> Option<&V> {
		self.counts.keys().next()
	}

	pub fn max(&self) -> Option<&V> {
		self.counts.keys().next_back()
	}

	pub fn distinct(&self) -> usize {
		self.counts.len()
	}

	pub fn total(&self) -> u64 {
		self.total
	}

	pub fn is_empty(&self) -> bool {
		self.total == 0
	}
}

impl<V: Ord + HeapSize> HeapSize for Multiset<V> {
	fn heap_size(&self) -> usize {
		self.counts.heap_size()
	}
}

#[cfg(test)]
mod tests;
