// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	array::from_fn,
	ops::{Add, Sub},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_model::key::tag::KeyTag;

pub const TAG_SLOTS: usize = 0x6C + 1;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KeyCounts {
	pub gets: u64,
	pub committed_gets: u64,
	pub contains: u64,
	pub sets: u64,
	pub removes: u64,
	pub get_calls: u64,
	pub committed_get_calls: u64,
	pub contains_calls: u64,
	pub set_calls: u64,
	pub remove_calls: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CountersSnapshot {
	pub gets: u64,
	pub committed_gets: u64,
	pub contains: u64,
	pub sets: u64,
	pub removes: u64,
	pub get_calls: u64,
	pub get_committed_calls: u64,
	pub contains_calls: u64,
	pub set_calls: u64,
	pub remove_calls: u64,
	pub ranges: u64,
}

impl CountersSnapshot {
	pub fn keys_read(&self) -> u64 {
		self.gets + self.committed_gets + self.contains
	}
}

impl Add for CountersSnapshot {
	type Output = Self;

	fn add(self, other: Self) -> Self {
		Self {
			gets: self.gets + other.gets,
			committed_gets: self.committed_gets + other.committed_gets,
			contains: self.contains + other.contains,
			sets: self.sets + other.sets,
			removes: self.removes + other.removes,
			get_calls: self.get_calls + other.get_calls,
			get_committed_calls: self.get_committed_calls + other.get_committed_calls,
			contains_calls: self.contains_calls + other.contains_calls,
			set_calls: self.set_calls + other.set_calls,
			remove_calls: self.remove_calls + other.remove_calls,
			ranges: self.ranges + other.ranges,
		}
	}
}

impl Sub for CountersSnapshot {
	type Output = Self;

	fn sub(self, before: Self) -> Self {
		Self {
			gets: self.gets - before.gets,
			committed_gets: self.committed_gets - before.committed_gets,
			contains: self.contains - before.contains,
			sets: self.sets - before.sets,
			removes: self.removes - before.removes,
			get_calls: self.get_calls - before.get_calls,
			get_committed_calls: self.get_committed_calls - before.get_committed_calls,
			contains_calls: self.contains_calls - before.contains_calls,
			set_calls: self.set_calls - before.set_calls,
			remove_calls: self.remove_calls - before.remove_calls,
			ranges: self.ranges - before.ranges,
		}
	}
}

#[derive(Default)]
struct TagCounts {
	gets: AtomicU64,
	committed_gets: AtomicU64,
	contains: AtomicU64,
	sets: AtomicU64,
	removes: AtomicU64,
	get_calls: AtomicU64,
	committed_get_calls: AtomicU64,
	contains_calls: AtomicU64,
	set_calls: AtomicU64,
	remove_calls: AtomicU64,
}

#[derive(Default)]
struct TotalCounts {
	gets: AtomicU64,
	committed_gets: AtomicU64,
	contains: AtomicU64,
	sets: AtomicU64,
	removes: AtomicU64,
	get_calls: AtomicU64,
	get_committed_calls: AtomicU64,
	contains_calls: AtomicU64,
	set_calls: AtomicU64,
	remove_calls: AtomicU64,
	ranges: AtomicU64,
}

struct CountersInner {
	totals: TotalCounts,
	per_tag: [TagCounts; TAG_SLOTS],
}

#[derive(Clone)]
pub struct Counters {
	inner: Arc<CountersInner>,
}

impl Default for Counters {
	fn default() -> Self {
		Self::new()
	}
}

impl Counters {
	pub fn new() -> Self {
		Self {
			inner: Arc::new(CountersInner {
				totals: TotalCounts::default(),
				per_tag: from_fn(|_| TagCounts::default()),
			}),
		}
	}

	pub fn snapshot(&self) -> CountersSnapshot {
		let totals = &self.inner.totals;
		CountersSnapshot {
			gets: totals.gets.load(Ordering::Relaxed),
			committed_gets: totals.committed_gets.load(Ordering::Relaxed),
			contains: totals.contains.load(Ordering::Relaxed),
			sets: totals.sets.load(Ordering::Relaxed),
			removes: totals.removes.load(Ordering::Relaxed),
			get_calls: totals.get_calls.load(Ordering::Relaxed),
			get_committed_calls: totals.get_committed_calls.load(Ordering::Relaxed),
			contains_calls: totals.contains_calls.load(Ordering::Relaxed),
			set_calls: totals.set_calls.load(Ordering::Relaxed),
			remove_calls: totals.remove_calls.load(Ordering::Relaxed),
			ranges: totals.ranges.load(Ordering::Relaxed),
		}
	}

	pub fn of(&self, tag: KeyTag) -> KeyCounts {
		let counts = self.tag(tag);
		KeyCounts {
			gets: counts.gets.load(Ordering::Relaxed),
			committed_gets: counts.committed_gets.load(Ordering::Relaxed),
			contains: counts.contains.load(Ordering::Relaxed),
			sets: counts.sets.load(Ordering::Relaxed),
			removes: counts.removes.load(Ordering::Relaxed),
			get_calls: counts.get_calls.load(Ordering::Relaxed),
			committed_get_calls: counts.committed_get_calls.load(Ordering::Relaxed),
			contains_calls: counts.contains_calls.load(Ordering::Relaxed),
			set_calls: counts.set_calls.load(Ordering::Relaxed),
			remove_calls: counts.remove_calls.load(Ordering::Relaxed),
		}
	}

	pub(crate) fn set_call(&self, kinds: impl IntoIterator<Item = KeyTag>) {
		let totals = &self.inner.totals;
		totals.set_calls.fetch_add(1, Ordering::Relaxed);
		let keys = self.per_kind(kinds, |c| &c.sets, |c| &c.set_calls);
		totals.sets.fetch_add(keys, Ordering::Relaxed);
	}

	pub(crate) fn get_call(&self, kinds: impl IntoIterator<Item = KeyTag>) {
		let totals = &self.inner.totals;
		totals.get_calls.fetch_add(1, Ordering::Relaxed);
		let keys = self.per_kind(kinds, |c| &c.gets, |c| &c.get_calls);
		totals.gets.fetch_add(keys, Ordering::Relaxed);
	}

	pub(crate) fn get_committed_call(&self, kinds: impl IntoIterator<Item = KeyTag>) {
		let totals = &self.inner.totals;
		totals.get_committed_calls.fetch_add(1, Ordering::Relaxed);
		let keys = self.per_kind(kinds, |c| &c.committed_gets, |c| &c.committed_get_calls);
		totals.committed_gets.fetch_add(keys, Ordering::Relaxed);
	}

	pub(crate) fn contains_call(&self, kinds: impl IntoIterator<Item = KeyTag>) {
		let totals = &self.inner.totals;
		totals.contains_calls.fetch_add(1, Ordering::Relaxed);
		let keys = self.per_kind(kinds, |c| &c.contains, |c| &c.contains_calls);
		totals.contains.fetch_add(keys, Ordering::Relaxed);
	}

	pub(crate) fn remove_call(&self, kinds: impl IntoIterator<Item = KeyTag>) {
		let totals = &self.inner.totals;
		totals.remove_calls.fetch_add(1, Ordering::Relaxed);
		let keys = self.per_kind(kinds, |c| &c.removes, |c| &c.remove_calls);
		totals.removes.fetch_add(keys, Ordering::Relaxed);
	}

	pub(crate) fn remove_key(&self, kind: KeyTag) {
		self.tag(kind).removes.fetch_add(1, Ordering::Relaxed);
		self.inner.totals.removes.fetch_add(1, Ordering::Relaxed);
	}

	pub(crate) fn range_call(&self) {
		self.inner.totals.ranges.fetch_add(1, Ordering::Relaxed);
	}

	fn tag(&self, tag: KeyTag) -> &TagCounts {
		&self.inner.per_tag[u8::from(tag) as usize]
	}

	fn per_kind(
		&self,
		kinds: impl IntoIterator<Item = KeyTag>,
		per_key: fn(&TagCounts) -> &AtomicU64,
		per_call: fn(&TagCounts) -> &AtomicU64,
	) -> u64 {
		let mut seen = [false; TAG_SLOTS];
		let mut keys = 0;
		for kind in kinds {
			let slot = u8::from(kind) as usize;
			let counts = &self.inner.per_tag[slot];
			per_key(counts).fetch_add(1, Ordering::Relaxed);
			if !seen[slot] {
				seen[slot] = true;
				per_call(counts).fetch_add(1, Ordering::Relaxed);
			}
			keys += 1;
		}
		keys
	}
}

#[cfg(test)]
mod tests;
