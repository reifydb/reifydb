// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Barrier, thread, thread::sleep};

use reifydb_value::value::duration::Duration;

use super::*;

#[test]
fn test_concurrent_commits_dont_skip_done_until_versions() {
	for iteration in 0..ITERATIONS {
		let oracle = Arc::new(create_test_oracle(0));
		let mut handles = vec![];

		for i in 0..NUM_CONCURRENT {
			let oracle_clone = oracle.clone();

			let key = create_test_key(&format!("key_{}_{}", iteration, i));

			let handle = thread::spawn(move || {
				let mut conflicts = ConflictManager::new();
				conflicts.mark_write(&key);

				let (result, _) = oracle_clone
					.new_commit(CommitVersion(1), conflicts, no_deltas(), None)
					.unwrap();

				match result {
					CreateCommitResult::Success {
						version,
						..
					} => {
						if i % 3 == 0 {
							sleep(Duration::from_microseconds(100).unwrap().to_std());
						}
						oracle_clone.done_commit(version);
						Some(version)
					}
					CreateCommitResult::Conflict(_) => None,
					CreateCommitResult::TooOld => None,
				}
			});
			handles.push(handle);
		}

		let mut version_max = CommitVersion(0);
		let mut success_count = 0;
		for handle in handles {
			if let Some(v) = handle.join().unwrap() {
				version_max = version_max.max(v);
				success_count += 1;
			}
		}

		assert_eq!(
			success_count, NUM_CONCURRENT,
			"Expected {} successful commits, got {}",
			NUM_CONCURRENT, success_count
		);

		let reached = oracle.command.wait_for_mark_timeout(version_max, Duration::from_seconds(5).unwrap());
		assert!(reached, "done until did not reach {} within timeout", version_max.0);

		let done_until = oracle.command.done_until();
		assert_eq!(
			done_until, version_max,
			"Done until race condition detected! done_until={} but version_max={}. \
			 Some version was skipped.",
			done_until.0, version_max.0
		);
	}
}

#[test]
fn test_version_begin_ordering() {
	let oracle = Arc::new(create_test_oracle(0));
	let barrier = Arc::new(Barrier::new(10));

	let mut handles = vec![];

	for i in 0..10 {
		let oracle_clone = oracle.clone();
		let barrier_clone = barrier.clone();
		let key = create_test_key(&format!("order_key_{}", i));

		let handle = thread::spawn(move || {
			barrier_clone.wait();

			let mut conflicts = ConflictManager::new();
			conflicts.mark_write(&key);

			let (result, _) =
				oracle_clone.new_commit(CommitVersion(1), conflicts, no_deltas(), None).unwrap();

			if let CreateCommitResult::Success {
				version,
				..
			} = result
			{
				oracle_clone.done_commit(version);
				version
			} else {
				CommitVersion(0)
			}
		});
		handles.push(handle);
	}

	let mut versions: Vec<u64> = vec![];
	for handle in handles {
		let v = handle.join().unwrap();
		if v.0 > 0 {
			versions.push(v.0);
		}
	}

	versions.sort();
	for i in 1..versions.len() {
		assert_eq!(
			versions[i],
			versions[i - 1] + 1,
			"Version gap detected: {} -> {}. Versions should be contiguous.",
			versions[i - 1],
			versions[i]
		);
	}

	let expected = *versions.last().unwrap_or(&0);
	let reached = oracle.command.wait_for_mark_timeout(CommitVersion(expected), Duration::from_seconds(5).unwrap());
	assert!(reached, "done until did not reach {} within timeout", expected);

	let done_until = oracle.command.done_until();
	assert_eq!(done_until.0, expected, "Done until should be at highest committed version");
}

#[test]
fn sustained_concurrent_disjoint_commits_all_reach_done_until() {
	let oracle = Arc::new(create_test_oracle(0));
	let mut handles = vec![];

	for t in 0..THREADS {
		let oracle = oracle.clone();
		handles.push(thread::spawn(move || {
			let mut version_max = CommitVersion(0);
			for i in 0..PER_THREAD {
				let key = create_test_key(&format!("key_{}_{}", t, i));
				let mut conflicts = ConflictManager::new();
				conflicts.mark_write(&key);
				match oracle.new_commit(CommitVersion(1), conflicts, no_deltas(), None).unwrap().0 {
					CreateCommitResult::Success {
						version,
						..
					} => {
						oracle.done_commit(version);
						version_max = version_max.max(version);
					}
					other => panic!(
						"disjoint keys must never conflict, got variant {:?}",
						discriminant(&other)
					),
				}
			}
			version_max
		}));
	}

	let mut version_max = CommitVersion(0);
	for handle in handles {
		version_max = version_max.max(handle.join().unwrap());
	}

	let reached = oracle.command.wait_for_mark_timeout(version_max, Duration::from_seconds(5).unwrap());
	assert!(
		reached,
		"done_until stalled below {}; a commit was serviced without registering on \
		 done until or a waiter was never woken",
		version_max.0
	);
}
