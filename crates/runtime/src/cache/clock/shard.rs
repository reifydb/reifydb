// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, hash::Hash, mem};

use xxhash_rust::xxh3::Xxh3Builder;

use crate::{
	cache::clock::PutOutcome,
	sync::atomic::{AtomicBool, Ordering},
};

struct Slot<K, V> {
	key: K,
	value: V,
	weight: usize,
	charge: usize,
	used: AtomicBool,
}

pub(crate) struct ClockShard<K, V> {
	index: HashMap<K, usize, Xxh3Builder>,
	slots: Vec<Option<Slot<K, V>>>,
	free: Vec<usize>,
	hand: usize,
	bytes: usize,
	payload: usize,
	budget: usize,
	evictions: u64,
}

impl<K, V> ClockShard<K, V>
where
	K: Hash + Eq + Clone,
	V: Clone,
{
	pub(crate) fn new(budget: usize) -> Self {
		Self {
			index: HashMap::with_hasher(Xxh3Builder::new()),
			slots: Vec::new(),
			free: Vec::new(),
			hand: 0,
			bytes: 0,
			payload: 0,
			budget,
			evictions: 0,
		}
	}

	pub(crate) fn get(&self, key: &K) -> Option<V> {
		let slot = self.slots[*self.index.get(key)?].as_ref()?;
		slot.used.store(true, Ordering::Relaxed);
		Some(slot.value.clone())
	}

	pub(crate) fn put(&mut self, key: K, value: V, weight: usize, charge: usize) -> PutOutcome<V> {
		if charge > self.budget {
			return PutOutcome::Refused(self.remove(&key));
		}
		if let Some(&at) = self.index.get(&key) {
			let Some(slot) = self.slots[at].as_mut() else {
				panic!("clock shard index points at an empty slot");
			};
			self.bytes = self.bytes - slot.charge + charge;
			self.payload = self.payload - slot.weight + weight;
			slot.weight = weight;
			slot.charge = charge;
			slot.used.store(true, Ordering::Relaxed);
			let old = mem::replace(&mut slot.value, value);
			self.sweep();
			return PutOutcome::Replaced(old);
		}
		let slot = Slot {
			key: key.clone(),
			value,
			weight,
			charge,
			used: AtomicBool::new(false),
		};
		let at = match self.free.pop() {
			Some(at) => {
				self.slots[at] = Some(slot);
				at
			}
			None => {
				self.slots.push(Some(slot));
				self.slots.len() - 1
			}
		};
		self.index.insert(key, at);
		self.bytes += charge;
		self.payload += weight;
		self.sweep();
		PutOutcome::Inserted
	}

	pub(crate) fn remove(&mut self, key: &K) -> Option<V> {
		let at = *self.index.get(key)?;
		Some(self.vacate(at).value)
	}

	pub(crate) fn retain(&mut self, keep: &mut impl FnMut(&K, &V) -> bool) {
		for at in 0..self.slots.len() {
			let drop = match &self.slots[at] {
				Some(slot) => !keep(&slot.key, &slot.value),
				None => false,
			};
			if drop {
				self.vacate(at);
			}
		}
	}

	pub(crate) fn contains_key(&self, key: &K) -> bool {
		self.index.contains_key(key)
	}

	pub(crate) fn clear(&mut self) {
		self.index.clear();
		self.slots.clear();
		self.free.clear();
		self.hand = 0;
		self.bytes = 0;
		self.payload = 0;
	}

	pub(crate) fn len(&self) -> usize {
		self.index.len()
	}

	pub(crate) fn bytes(&self) -> usize {
		self.bytes
	}

	pub(crate) fn payload(&self) -> usize {
		self.payload
	}

	pub(crate) fn evictions(&self) -> u64 {
		self.evictions
	}

	fn sweep(&mut self) {
		while self.bytes > self.budget {
			if self.hand >= self.slots.len() {
				self.hand = 0;
			}
			let at = self.hand;
			self.hand += 1;
			let evict = match &self.slots[at] {
				Some(slot) => !slot.used.swap(false, Ordering::Relaxed),
				None => false,
			};
			if evict {
				self.vacate(at);
				self.evictions += 1;
			}
		}
	}

	fn vacate(&mut self, slot: usize) -> Slot<K, V> {
		let Some(vacated) = self.slots[slot].take() else {
			panic!("clock shard vacated an empty slot");
		};
		self.index.remove(&vacated.key);
		self.bytes -= vacated.charge;
		self.payload -= vacated.weight;
		self.free.push(slot);
		vacated
	}
}
