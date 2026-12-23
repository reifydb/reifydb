// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry<V> {
	Row(V),
	Deleted,
	Absent,
}

impl<V> Entry<V> {
	pub fn row(value: V) -> Self {
		Entry::Row(value)
	}

	pub fn deleted() -> Self {
		Entry::Deleted
	}

	pub fn absent() -> Self {
		Entry::Absent
	}

	pub fn value(&self) -> Option<&V> {
		match self {
			Entry::Row(value) => Some(value),
			Entry::Deleted | Entry::Absent => None,
		}
	}

	pub fn resolves(&self) -> bool {
		match self {
			Entry::Row(_) | Entry::Deleted | Entry::Absent => true,
		}
	}

	pub fn evictable(&self, removals: bool) -> bool {
		match self {
			Entry::Row(_) | Entry::Absent => true,
			Entry::Deleted => removals,
		}
	}

	fn removal(&self) -> bool {
		matches!(self, Entry::Deleted)
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PinnedCount {
	removals: usize,
	total: usize,
}

impl PinnedCount {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn insert<V>(&mut self, entry: &Entry<V>) {
		self.total += 1;
		if entry.removal() {
			self.removals += 1;
		}
	}

	pub fn remove<V>(&mut self, entry: &Entry<V>) {
		self.total -= 1;
		if entry.removal() {
			self.removals -= 1;
		}
	}

	pub fn replace<V>(&mut self, before: &Entry<V>, after: &Entry<V>) {
		match (before.removal(), after.removal()) {
			(false, true) => self.removals += 1,
			(true, false) => self.removals -= 1,
			_ => {}
		}
	}

	pub fn removals(&self) -> usize {
		self.removals
	}

	pub fn total(&self) -> usize {
		self.total
	}

	pub fn has_victim(&self, removals: bool) -> bool {
		if removals {
			return self.total > 0;
		}
		self.total > self.removals
	}
}

#[cfg(test)]
mod tests;
