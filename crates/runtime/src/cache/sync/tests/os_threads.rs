// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Barrier,
		atomic::{AtomicUsize, Ordering},
	},
	thread::spawn,
};

use super::*;

#[test]
fn get_with_runs_the_initializer_once_under_concurrent_misses() {
	fn arc_footprint(_key: &u64, value: &Arc<str>) -> CacheFootprint {
		CacheFootprint {
			heap: 2 * size_of::<usize>() + value.len(),
			payload: size_of::<u64>() + value.len(),
		}
	}
	let cache: Arc<SyncLru<u64, Arc<str>>> = Arc::new(SyncLru::measured(8, arc_footprint));
	let runs = Arc::new(AtomicUsize::new(0));
	let barrier = Arc::new(Barrier::new(8));
	let handles: Vec<_> = (0..8)
		.map(|_| {
			let cache = Arc::clone(&cache);
			let runs = Arc::clone(&runs);
			let barrier = Arc::clone(&barrier);
			spawn(move || {
				barrier.wait();
				cache.get_with(1, || {
					runs.fetch_add(1, Ordering::Relaxed);
					Arc::from("value")
				})
			})
		})
		.collect();
	let values: Vec<Arc<str>> = handles.into_iter().map(|h| h.join().unwrap()).collect();

	assert_eq!(
		runs.load(Ordering::Relaxed),
		1,
		"the initializer must run once per key, not once per racing caller"
	);
	for value in &values {
		assert!(Arc::ptr_eq(value, &values[0]), "every racer must observe one allocation");
	}
	cache.run_pending_tasks();
	let usage = cache.memory_usage().expect("measured cache must report usage");
	assert_eq!(usage.entries, Count::new(1), "a single-flight insert must be counted exactly once");
}
