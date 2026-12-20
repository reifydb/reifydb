// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{byte_size::ByteSize, count::Count};

use super::{ClockCache, PutOutcome, SHARDS};

const WIDE: ByteSize = ByteSize::from_mib(64);

fn weight(_key: &u64, value: &Vec<u8>) -> usize {
	value.len()
}

fn value(len: usize) -> Vec<u8> {
	vec![7u8; len]
}

fn charge_of(len: usize) -> u64 {
	// The charge of one entry is measured, so a recalibrated overhead never breaks these tests.
	let probe = ClockCache::new(WIDE, weight);
	probe.put(0, value(len));
	probe.memory_usage().resident.as_bytes()
}

fn sized_for(entries_per_shard: u64, len: usize) -> ClockCache<u64, Vec<u8>> {
	ClockCache::new(ByteSize::from_bytes(charge_of(len) * entries_per_shard * SHARDS as u64), weight)
}

fn present(cache: &ClockCache<u64, Vec<u8>>, keys: impl IntoIterator<Item = u64>) -> Vec<u64> {
	keys.into_iter().filter(|key| cache.contains_key(key)).collect()
}

#[test]
fn bytes_never_exceed_the_budget_after_any_put() {
	// Without the sweep after insert the cache grows past its budget and the process past its memory plan.
	let cache = sized_for(4, 100);
	for key in 0..2_000u64 {
		cache.put(key, value(50 + (key as usize * 37) % 200));
		let usage = cache.memory_usage();
		assert!(
			usage.resident <= cache.budget(),
			"put {key} left {} resident over a {} budget",
			usage.resident,
			cache.budget()
		);
	}
	assert!(cache.evictions() > 0, "a stream far past the budget must evict");
}

#[test]
fn a_replace_charges_only_the_new_value() {
	// Adding the new weight without taking off the old one leaks budget until the cache holds nothing.
	let cache = ClockCache::new(WIDE, weight);
	assert_eq!(cache.put(1, value(300)), PutOutcome::Inserted, "a first put must report an insert");
	let big = cache.memory_usage();
	assert_eq!(
		cache.put(1, value(100)),
		PutOutcome::Replaced(value(300)),
		"a replace must hand back the old value"
	);
	let small = cache.memory_usage();
	assert_eq!(small.entries, Count::new(1), "a replace must not add an entry");
	assert_eq!(big.resident.as_bytes() - small.resident.as_bytes(), 200);
	assert_eq!(small.payload, ByteSize::from_bytes(100));
	assert_eq!(cache.get(&1), Some(value(100)));
}

#[test]
fn an_oversized_put_stores_nothing_and_drops_the_old_value() {
	// Keeping the old value after a refused replace serves a row the store already overwrote.
	let cache = ClockCache::new(ByteSize::from_kib(16), weight);
	assert_eq!(cache.put(1, value(10)), PutOutcome::Inserted);
	assert_eq!(
		cache.put(1, value(64 * 1024)),
		PutOutcome::Refused(Some(value(10))),
		"a refused replace must hand back the old value it removed"
	);
	assert_eq!(cache.get(&1), None, "neither the old nor the oversized value may be served");
	assert_eq!(cache.put(2, value(64 * 1024)), PutOutcome::Refused(None), "a refused insert removed nothing");
	assert!(!cache.contains_key(&2));
	assert_eq!(cache.len(), 0);
	assert_eq!(cache.memory_usage().resident, ByteSize::ZERO);
	assert_eq!(cache.memory_usage().payload, ByteSize::ZERO);
}

#[test]
fn a_hot_set_survives_a_stream_of_one_time_keys() {
	// A cache that evicts by insert order alone loses every hot key to a scan of keys read once.
	let cache = sized_for(24, 64);
	let hot: Vec<u64> = (0..32).collect();
	for key in &hot {
		cache.put(*key, value(64));
	}
	for once in 1_000..21_000u64 {
		cache.put(once, value(64));
		for key in &hot {
			assert!(cache.get(key).is_some(), "hot key {key} was evicted by one-time key {once}");
		}
	}
	assert!(cache.evictions() >= 19_000, "the one-time keys must have been evicted instead");
}

#[test]
fn a_new_entry_starts_unused_and_is_evicted_before_a_reread_one() {
	// An entry inserted as used costs a re-read entry its place, so one scan can flush the working set.
	let cache = sized_for(8, 64);
	for key in 0..(8 * SHARDS as u64 * 4) {
		cache.put(key, value(64));
	}
	let kept = present(&cache, 0..(8 * SHARDS as u64 * 4));
	for key in &kept {
		assert!(cache.get(key).is_some());
	}
	let evictions = cache.evictions();
	cache.put(u64::MAX, value(64));
	assert_eq!(cache.evictions(), evictions + 1, "a full shard must evict exactly one entry for one insert");
	assert!(!cache.contains_key(&u64::MAX), "the unused newcomer must be the one the clock takes");
	assert_eq!(present(&cache, kept.iter().copied()), kept, "no re-read entry may be evicted");
}

#[test]
fn a_remove_drops_the_entry_and_its_bytes() {
	// A remove that leaves the entry serves a deleted row; one that leaves the bytes shrinks the budget for good.
	let cache = ClockCache::new(WIDE, weight);
	cache.put(1, value(40));
	cache.put(2, value(60));
	assert_eq!(cache.remove(&1), Some(value(40)));
	assert_eq!(cache.remove(&1), None, "a second remove must find nothing");
	assert_eq!(cache.get(&1), None);
	assert_eq!(cache.get(&2), Some(value(60)), "a remove must not touch a sibling");
	assert_eq!(cache.len(), 1);
	assert_eq!(cache.memory_usage().resident.as_bytes(), charge_of(60));
	assert_eq!(cache.remove(&2), Some(value(60)));
	assert!(cache.is_empty());
	assert_eq!(cache.memory_usage().resident, ByteSize::ZERO);
}

#[test]
fn retain_keeps_exactly_the_matching_entries() {
	// A retain that skips a shard or keeps the bytes of dropped entries leaves dropped operators readable.
	let cache = ClockCache::new(WIDE, weight);
	for key in 0..200u64 {
		cache.put(key, value(32));
	}
	cache.retain(|key, _| key % 2 == 0);
	assert_eq!(present(&cache, 0..200), (0..200).filter(|key| key % 2 == 0).collect::<Vec<u64>>());
	assert_eq!(cache.len(), 100);
	assert_eq!(cache.memory_usage().resident.as_bytes(), 100 * charge_of(32));
	assert_eq!(cache.evictions(), 0, "a retain is not an eviction");
}

#[test]
fn a_miss_returns_none_and_changes_nothing() {
	// A miss that inserts or charges bytes turns a read-only cache into one that readers fill.
	let cache = ClockCache::new(WIDE, weight);
	cache.put(1, value(8));
	let before = cache.memory_usage();
	assert_eq!(cache.get(&2), None);
	assert!(!cache.contains_key(&2));
	assert_eq!(cache.memory_usage(), before);
	assert_eq!(cache.len(), 1);
}

#[test]
fn memory_usage_counts_entries_resident_and_payload() {
	// The metrics surface reads these numbers; a wrong count hides a cache that outgrew its budget.
	let cache = ClockCache::new(WIDE, weight);
	assert_eq!(cache.memory_usage().entries, Count::new(0));
	assert_eq!(cache.memory_usage().resident, ByteSize::ZERO);
	cache.put(1, value(100));
	cache.put(2, value(100));
	cache.put(3, value(250));
	let usage = cache.memory_usage();
	assert_eq!(usage.entries, Count::new(3));
	assert_eq!(usage.payload, ByteSize::from_bytes(450));
	assert_eq!(usage.resident.as_bytes(), 2 * charge_of(100) + charge_of(250));
	assert!(usage.resident > usage.payload, "resident must include the per-entry overhead");
	cache.clear();
	assert_eq!(cache.memory_usage(), Default::default(), "clear must release every byte");
	assert!(cache.is_empty());
}

#[test]
fn evictions_count_every_entry_the_clock_removed() {
	// Without the count the metrics cannot tell a too-small budget from a cold workload.
	let cache = sized_for(4, 64);
	let puts = 1_000u64;
	for key in 0..puts {
		cache.put(key, value(64));
	}
	assert_eq!(cache.evictions(), puts - cache.len() as u64, "every put that is gone was evicted");
	let survivor = present(&cache, 0..puts)[0];
	cache.remove(&survivor);
	assert_eq!(cache.evictions(), puts - cache.len() as u64 - 1, "a remove is not an eviction");
}

#[test]
fn contains_key_never_changes_what_the_clock_evicts() {
	// An existence check that sets the used bit lets a probe keep a cold entry alive at the cost of a hot one.
	let checked = sized_for(8, 64);
	let unchecked = sized_for(8, 64);
	let gotten = sized_for(8, 64);
	let filled = 8 * SHARDS as u64 * 2;
	for key in 0..filled {
		for cache in [&checked, &unchecked, &gotten] {
			cache.put(key, value(64));
		}
	}
	let probed: Vec<u64> = present(&checked, 0..filled).into_iter().step_by(2).collect();
	assert!(!probed.is_empty(), "the fill must leave entries to probe");
	for key in &probed {
		assert!(checked.contains_key(key));
		gotten.get(key);
	}
	let fresh = filled..(filled + SHARDS as u64 * 4);
	for key in fresh.clone() {
		for cache in [&checked, &unchecked, &gotten] {
			cache.put(key, value(64));
		}
	}
	let end = 0..fresh.end;
	assert_ne!(
		present(&gotten, end.clone()),
		present(&unchecked, end.clone()),
		"a probe that sets the used bit must change eviction, or this window cannot detect it"
	);
	assert_eq!(
		present(&checked, end.clone()),
		present(&unchecked, end),
		"probing with contains_key must leave eviction exactly as without the probe"
	);
}
