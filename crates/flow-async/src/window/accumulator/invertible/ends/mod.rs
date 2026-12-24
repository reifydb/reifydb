// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;

#[operator_state]
#[derive(Debug, Clone, PartialEq)]
pub struct Ends<K, V> {
	first: Option<(K, V)>,
	prev: Option<(K, V)>,
	newest: Option<(K, V)>,
	count: u64,
}

impl<K, V> Default for Ends<K, V> {
	fn default() -> Self {
		Self {
			first: None,
			prev: None,
			newest: None,
			count: 0,
		}
	}
}

impl<K: Clone, V: Clone> Ends<K, V> {
	pub fn push(&mut self, key: &K, value: &V) {
		let entry = (key.clone(), value.clone());
		if self.first.is_none() {
			self.first = Some(entry.clone());
		}
		self.prev = self.newest.replace(entry);
		self.count += 1;
	}

	pub fn append(&mut self, newer: &Ends<K, V>) {
		if newer.count == 0 {
			return;
		}
		if self.count == 0 {
			*self = newer.clone();
			return;
		}
		self.prev = if newer.count >= 2 {
			newer.prev.clone()
		} else {
			self.newest.take()
		};
		self.newest = newer.newest.clone();
		self.count += newer.count;
	}
}

impl<K, V> Ends<K, V> {
	pub fn first(&self) -> Option<&(K, V)> {
		self.first.as_ref()
	}

	pub fn prev(&self) -> Option<&(K, V)> {
		self.prev.as_ref()
	}

	pub fn newest(&self) -> Option<&(K, V)> {
		self.newest.as_ref()
	}

	pub fn count(&self) -> u64 {
		self.count
	}

	pub fn is_empty(&self) -> bool {
		self.count == 0
	}
}

impl<K: HeapSize, V: HeapSize> HeapSize for Ends<K, V> {
	fn heap_size(&self) -> usize {
		self.first.heap_size() + self.prev.heap_size() + self.newest.heap_size()
	}
}

#[cfg(test)]
mod tests;
