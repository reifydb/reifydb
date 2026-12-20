// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod shard;

use std::hash::{BuildHasher, Hash};

use reifydb_value::{byte_size::ByteSize, count::Count};
use xxhash_rust::xxh3::Xxh3Builder;

use crate::{
	cache::{clock::shard::ClockShard, sync::CacheMemory},
	sync::rwlock::RwLock,
};

pub const CLOCK_ENTRY_OVERHEAD: usize = 199;

const SHARDS: usize = 16;

pub type WeightFn<K, V> = fn(&K, &V) -> usize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutOutcome<V> {
	Inserted,
	Replaced(V),
	Refused(Option<V>),
}

pub struct ClockCache<K, V>
where
	K: Hash + Eq + Clone + Send + Sync + 'static,
	V: Clone + Send + Sync + 'static,
{
	shards: Box<[RwLock<ClockShard<K, V>>; SHARDS]>,
	hasher: Xxh3Builder,
	budget: ByteSize,
	weight: WeightFn<K, V>,
}

impl<K, V> ClockCache<K, V>
where
	K: Hash + Eq + Clone + Send + Sync + 'static,
	V: Clone + Send + Sync + 'static,
{
	pub fn new(budget: ByteSize, weight: WeightFn<K, V>) -> Self {
		let shard_budget = budget.as_bytes() as usize / SHARDS;
		Self {
			shards: (0..SHARDS)
				.map(|_| RwLock::new(ClockShard::new(shard_budget)))
				.collect::<Vec<_>>()
				.into_boxed_slice()
				.try_into()
				.unwrap_or_else(|_| unreachable!("exactly SHARDS shards were built")),
			hasher: Xxh3Builder::new(),
			budget,
			weight,
		}
	}

	pub fn get(&self, key: &K) -> Option<V> {
		self.shard(key).read().get(key)
	}

	pub fn put(&self, key: K, value: V) -> PutOutcome<V> {
		let charge = self.charge(&key, &value);
		let weight = charge - CLOCK_ENTRY_OVERHEAD;
		self.shard(&key).write().put(key, value, weight, charge)
	}

	pub fn remove(&self, key: &K) -> Option<V> {
		self.shard(key).write().remove(key)
	}

	pub fn retain(&self, keep: impl FnMut(&K, &V) -> bool) {
		let mut keep = keep;
		for shard in self.shards.iter() {
			shard.write().retain(&mut keep);
		}
	}

	pub fn contains_key(&self, key: &K) -> bool {
		self.shard(key).read().contains_key(key)
	}

	pub fn clear(&self) {
		for shard in self.shards.iter() {
			shard.write().clear();
		}
	}

	pub fn len(&self) -> usize {
		self.shards.iter().map(|shard| shard.read().len()).sum()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn budget(&self) -> ByteSize {
		self.budget
	}

	pub fn memory_usage(&self) -> CacheMemory {
		let mut memory = CacheMemory::default();
		for shard in self.shards.iter() {
			let shard = shard.read();
			memory.entries = Count::new(memory.entries.as_u64() + shard.len() as u64);
			memory.resident = ByteSize::from_bytes(memory.resident.as_bytes() + shard.bytes() as u64);
			memory.payload = ByteSize::from_bytes(memory.payload.as_bytes() + shard.payload() as u64);
		}
		memory
	}

	pub fn evictions(&self) -> u64 {
		self.shards.iter().map(|shard| shard.read().evictions()).sum()
	}

	fn shard(&self, key: &K) -> &RwLock<ClockShard<K, V>> {
		&self.shards[self.hasher.hash_one(key) as usize % SHARDS]
	}

	fn charge(&self, key: &K, value: &V) -> usize {
		(self.weight)(key, value) + CLOCK_ENTRY_OVERHEAD
	}
}

#[cfg(test)]
mod tests;
