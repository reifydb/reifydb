// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::SlabLru;

#[test]
fn test_basic_operations() {
	let mut cache = SlabLru::new(2);

	assert_eq!(cache.put(1, "a"), None);
	assert_eq!(cache.put(2, "b"), None);
	assert_eq!(cache.get(&1), Some("a"));
	assert_eq!(cache.get(&2), Some("b"));
	assert_eq!(cache.len(), 2);
}

#[test]
fn test_eviction_removes_lru() {
	let mut cache = SlabLru::new(2);

	cache.put(1, "a");
	cache.put(2, "b");

	let evicted = cache.put(3, "c");

	assert_eq!(evicted, None);
	assert_eq!(cache.get(&1), None);
	assert_eq!(cache.get(&2), Some("b"));
	assert_eq!(cache.get(&3), Some("c"));
	assert_eq!(cache.len(), 2);
}

#[test]
fn test_get_promotes_recency() {
	let mut cache = SlabLru::new(2);

	cache.put(1, "a");
	cache.put(2, "b");
	cache.get(&1);
	cache.put(3, "c");

	assert_eq!(cache.get(&1), Some("a"));
	assert_eq!(cache.get(&2), None);
	assert_eq!(cache.get(&3), Some("c"));
}

#[test]
fn test_update_existing_returns_old_and_keeps_len() {
	let mut cache = SlabLru::new(2);

	cache.put(1, "a");
	let old = cache.put(1, "b");

	assert_eq!(old, Some("a"));
	assert_eq!(cache.get(&1), Some("b"));
	assert_eq!(cache.len(), 1);
}

#[test]
fn test_remove() {
	let mut cache = SlabLru::new(2);

	cache.put(1, "a");
	cache.put(2, "b");

	assert_eq!(cache.remove(&1), Some("a"));
	assert_eq!(cache.get(&1), None);
	assert_eq!(cache.len(), 1);
	assert_eq!(cache.remove(&999), None);
}

#[test]
fn test_clear_then_reuse() {
	let mut cache = SlabLru::new(2);

	cache.put(1, "a");
	cache.put(2, "b");
	cache.clear();

	assert_eq!(cache.len(), 0);
	assert!(cache.is_empty());

	assert_eq!(cache.put(5, "e"), None);
	assert_eq!(cache.get(&5), Some("e"));
}

#[test]
fn test_contains_key_does_not_promote() {
	let mut cache = SlabLru::new(2);

	cache.put(1, "a");
	cache.put(2, "b");

	assert!(cache.contains_key(&1));
	cache.put(3, "c");

	assert_eq!(cache.get(&1), None);
	assert_eq!(cache.get(&2), Some("b"));
}

#[test]
fn test_keys_yields_every_resident_key() {
	let mut cache = SlabLru::new(2);
	cache.put(1, "a");
	cache.put(2, "b");
	cache.put(3, "c");

	let mut keys: Vec<i32> = cache.keys().copied().collect();
	keys.sort_unstable();
	assert_eq!(keys, vec![2, 3], "keys() must reflect exactly the resident set after eviction");
}

#[test]
#[should_panic(expected = "capacity must be greater than 0")]
fn test_zero_capacity_panics() {
	let _cache: SlabLru<i32, i32> = SlabLru::new(0);
}

#[test]
fn test_pop_tail_removes_lru_first() {
	let mut cache = SlabLru::unbounded();
	cache.put(1, "a");
	cache.put(2, "b");
	cache.put(3, "c");
	cache.get(&1);

	assert_eq!(cache.pop_tail(), Some((2, "b")));
	assert_eq!(cache.pop_tail(), Some((3, "c")));
	assert_eq!(cache.len(), 1);
	assert_eq!(cache.get(&2), None);
	assert_eq!(cache.pop_tail(), Some((1, "a")));
	assert_eq!(cache.pop_tail(), None);
	assert!(cache.is_empty());

	cache.put(9, "z");
	assert_eq!(cache.get(&9), Some("z"));
}

#[test]
fn test_unbounded_never_evicts_on_put() {
	let mut cache = SlabLru::unbounded();
	for k in 0..10_000i32 {
		cache.put(k, k);
	}
	assert_eq!(cache.len(), 10_000);
	assert_eq!(cache.get(&0), Some(0));
}

#[test]
fn test_slab_recycles_slots_no_unbounded_growth() {
	let cap = 8usize;
	let mut cache = SlabLru::new(cap);
	for k in 0..1000i32 {
		cache.put(k, k * 10);
		assert!(cache.len() <= cap);
	}

	assert_eq!(cache.len(), cap);
	assert_eq!(cache.nodes.len(), cap);
	assert!(cache.free.is_empty());

	for k in (1000 - cap as i32)..1000 {
		assert_eq!(cache.get(&k), Some(k * 10));
	}
	assert_eq!(cache.get(&0), None);
}
