// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Barrier, thread};

use super::*;

#[test]
fn concurrent_fills_evictions_and_invalidates_never_overstate_coverage() {
	let domain = domain();
	let mut published = 0u64;
	let mut refused = 0u64;
	let mut evictions = 0u64;
	let violation: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

	for seed in SEEDS {
		// A yield before publish lets a shrink land in the gap, otherwise a starved run never races.
		let cache = ModelCache::with_interlock(2, Box::new(|_| thread::yield_now()));
		let barrier = Arc::new(Barrier::new(THREADS));
		let version = Arc::new(AtomicU64::new(1));
		let mut handles = Vec::with_capacity(THREADS);
		for id in 0..THREADS {
			let cache = cache.clone();
			let barrier = barrier.clone();
			let version = version.clone();
			let violation = violation.clone();
			let domain = domain.clone();
			handles.push(thread::spawn(move || {
				let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(id as u64));
				for round in 0..ROUNDS {
					for _ in 0..STEPS {
						step(&cache, &mut rng, &domain, &version);
					}
					barrier.wait();
					if id == 0
						&& let Some(at) = cache.overstated(&domain)
					{
						let mut slot = violation.lock();
						if slot.is_none() {
							*slot = Some(format!(
								"seed {seed} round {round}: {:?} covered but not resident",
								at.as_slice()
							));
						}
					}
					barrier.wait();
				}
			}));
		}
		for handle in handles {
			handle.join().expect("a stress thread must not panic");
		}
		published += cache.published.load(Ordering::Relaxed);
		refused += cache.refused.load(Ordering::Relaxed);
		evictions += cache.evictions.load(Ordering::Relaxed);
	}

	assert_eq!(violation.lock().clone(), None, "coverage overstated what RAM holds");
	assert!(published > 1000, "only {published} claims published: nothing was ever claimed to overstate");
	assert!(evictions > 100, "only {evictions} evictions: the capacity cap never forced the retraction path");
	assert!(refused > 10, "only {refused} claims refused by a token: the fill-versus-shrink race never ran");
}
