// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use super::*;

#[test]
fn concurrent_accumulation() {
	let acc = std::sync::Arc::new(StatementMetricsAccumulator::new());
	let threads: usize = 4;
	let ops_per_thread: usize = 1000;

	let handles: Vec<_> = (0..threads)
		.map(|t| {
			let acc = std::sync::Arc::clone(&acc);
			thread::spawn(move || {
				for _ in 0..ops_per_thread {
					// All threads record against the same fingerprint
					acc.record(fp(42), "shared_query", micros(10), micros(5), 1, true);
					// Each thread also records against its own fingerprint
					acc.record(fp(100 + t as u128), "own_query", micros(10), micros(5), 1, true);
				}
			})
		})
		.collect();

	for h in handles {
		h.join().unwrap();
	}

	let snap = acc.snapshot();
	// 1 shared + 4 per-thread = 5 entries
	assert_eq!(snap.len(), 5);

	let shared = snap.iter().find(|(k, _)| *k == fp(42)).unwrap();
	assert_eq!(shared.1.calls(), (threads * ops_per_thread) as u64);

	for t in 0..threads {
		let own = snap.iter().find(|(k, _)| *k == fp(100 + t as u128)).unwrap();
		assert_eq!(own.1.calls(), ops_per_thread as u64);
	}
}
