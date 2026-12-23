// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Barrier,
	atomic::{AtomicU64, Ordering},
};

use super::*;

#[test]
fn test_lost_update_rejected_when_commits_race() {
	let key = as_key!(COUNTER);

	let mut lossy_rounds = 0usize;
	let mut first_loss: Option<(usize, u64, u64)> = None;

	for round in 0..ROUNDS {
		let engine = Arc::new(test_multi());

		let mut seed = engine.begin_command(engine.generate_transaction_id()).unwrap();
		seed.set(vec![(key.clone(), as_values!(0u64))]).unwrap();
		seed.commit().unwrap();

		let barrier = Arc::new(Barrier::new(THREADS));
		let committed = Arc::new(AtomicU64::new(0));

		let handles: Vec<_> = (0..THREADS)
			.map(|_| {
				let engine = Arc::clone(&engine);
				let barrier = Arc::clone(&barrier);
				let committed = Arc::clone(&committed);
				let key = key.clone();

				std::thread::spawn(move || {
					let mut txn = engine.begin_command(engine.generate_transaction_id()).unwrap();
					let current = read_counter(&mut txn, &key);

					barrier.wait();

					txn.set(vec![(key.clone(), as_values!(current + 1))]).unwrap();
					if txn.commit().is_ok() {
						committed.fetch_add(1, Ordering::SeqCst);
					}
				})
			})
			.collect();

		for handle in handles {
			handle.join().unwrap();
		}

		let mut verify = engine.begin_command(engine.generate_transaction_id()).unwrap();
		let observed = read_counter(&mut verify, &key);
		let succeeded = committed.load(Ordering::SeqCst);

		assert!(
			succeeded >= 1,
			"round {round}: all {THREADS} committers aborted and the counter stayed at {observed}. \
			 Aborting everyone would satisfy the no-lost-update check while making no progress, so the \
			 oracle must let at least one of a set of conflicting transactions through"
		);

		if observed != succeeded {
			lossy_rounds += 1;
			first_loss.get_or_insert((round, succeeded, observed));
		}
	}

	if let Some((round, succeeded, observed)) = first_loss {
		panic!(
			"{lossy_rounds} of {ROUNDS} rounds lost updates. First at round {round}: {succeeded} \
			 transactions each committed a read-modify-write of the same counter, but the counter only \
			 reached {observed}, so {} increment(s) were silently discarded. Concurrent committers \
			 validated against the same snapshot and none of them saw the others, because \
			 Oracle::new_commit releases its read lock after detect_conflicts and reacquires a write lock \
			 in register_committed, leaving a window where two conflicting transactions can both pass \
			 validation. A lost update is forbidden under serializability and under snapshot isolation \
			 alike, so this is a violation at any isolation level the engine claims to offer.",
			succeeded - observed
		);
	}
}
