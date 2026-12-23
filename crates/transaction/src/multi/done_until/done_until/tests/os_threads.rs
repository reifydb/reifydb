// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{thread, thread::sleep};

use super::*;

#[test]
fn test_high_concurrency() {
	let done_until = Arc::new(DoneUntil::new("concurrent".into()));

	let mut handles = vec![];

	for task_id in 0..NUM_TASKS {
		let wm = done_until.clone();
		let handle = thread::spawn(move || {
			for i in 0..OPS_PER_TASK {
				let version = CommitVersion((task_id * OPS_PER_TASK + i) as u64 + 1);
				wm.register_in_flight(version);
				wm.mark_finished(version);
			}
		});
		handles.push(handle);
	}

	for handle in handles {
		handle.join().unwrap();
	}

	let final_done = done_until.done_until();
	assert!(final_done.0 > 0, "Done until should have progressed");
}

#[test]
fn test_concurrent_wait_for_mark() {
	let done_until = Arc::new(DoneUntil::new("wait_concurrent".into()));
	let success_count = Arc::new(AtomicUsize::new(0));

	for i in 1..=10 {
		done_until.register_in_flight(CommitVersion(i));
	}

	let mut handles = vec![];

	for version in 1..=10 {
		let wm = done_until.clone();
		let counter = success_count.clone();
		let handle = thread::spawn(move || {
			if wm.wait_for_mark_timeout(CommitVersion(version), Duration::from_seconds(5).unwrap()) {
				counter.fetch_add(1, Ordering::Relaxed);
			}
		});
		handles.push(handle);
	}

	sleep(Duration::from_milliseconds(50).unwrap().to_std());

	for i in 1..=10 {
		done_until.mark_finished(CommitVersion(i));
	}

	for handle in handles {
		handle.join().unwrap();
	}

	assert_eq!(success_count.load(Ordering::Relaxed), 10);
}

#[cfg(not(reifydb_single_threaded))]
#[test]
fn with_advancer_reaches_done_until_after_coalesced_kicks() {
	let (_system, done_until) = done_until_with_live_advancer("coalesced");
	let done_until = Arc::new(done_until);
	let threads = 8u64;
	let per_thread = 2_000u64;
	let total = threads * per_thread;

	let mut handles = vec![];
	for thread_id in 0..threads {
		let wm = done_until.clone();
		handles.push(thread::spawn(move || {
			let first = thread_id * per_thread + 1;
			let last = (thread_id + 1) * per_thread;
			for version in first..=last {
				wm.register_in_flight(CommitVersion(version));
				wm.mark_finished(CommitVersion(version));
			}
		}));
	}
	for handle in handles {
		handle.join().unwrap();
	}

	assert!(
		done_until.wait_for_mark_timeout(CommitVersion(total), Duration::from_seconds(10).unwrap()),
		"advancer never reached the done-until mark: done_until={:?} expected {total}",
		done_until.done_until()
	);
}

#[cfg(not(reifydb_single_threaded))]
#[test]
fn waiter_registered_mid_drain_is_notified() {
	let (_system, done_until) = done_until_with_live_advancer("mid-drain");
	let done_until = Arc::new(done_until);

	for version in 1..=1_000 {
		done_until.register_in_flight(CommitVersion(version));
	}
	for version in 2..=1_000 {
		done_until.mark_finished(CommitVersion(version));
	}

	let mut waiters = vec![];
	for target in [65u64, 300, 700, 999, 1_000] {
		let wm = done_until.clone();
		waiters.push(thread::spawn(move || {
			wm.wait_for_mark_timeout(CommitVersion(target), Duration::from_seconds(5).unwrap())
		}));
	}

	done_until.mark_finished(CommitVersion(1));

	for waiter in waiters {
		assert!(waiter.join().unwrap(), "a waiter racing the drain must still be released");
	}
}

#[cfg(not(reifydb_single_threaded))]
#[test]
fn done_until_monotonic_under_concurrent_inline_and_advancer() {
	let (_system, done_until) = done_until_with_live_advancer("monotonic");
	let done_until = Arc::new(done_until);
	let counter = Arc::new(AtomicU64::new(0));
	let stop = Arc::new(AtomicBool::new(false));
	let total = 200_000u64;

	let sampler = {
		let wm = done_until.clone();
		let stop = stop.clone();
		thread::spawn(move || {
			let mut previous = 0u64;
			while !stop.load(Ordering::Relaxed) {
				let current = wm.done_until().0;
				assert!(current >= previous, "done_until regressed from {previous} to {current}");
				previous = current;
			}
		})
	};

	let mut handles = vec![];
	for _ in 0..4 {
		let wm = done_until.clone();
		let counter = counter.clone();
		handles.push(thread::spawn(move || {
			loop {
				let version = counter.fetch_add(1, Ordering::Relaxed) + 1;
				if version > total {
					break;
				}
				wm.register_in_flight(CommitVersion(version));
				wm.mark_finished(CommitVersion(version));
			}
		}));
	}
	for handle in handles {
		handle.join().unwrap();
	}
	assert!(
		done_until.wait_for_mark_timeout(CommitVersion(total), Duration::from_seconds(10).unwrap()),
		"the done-until mark must reach the last version"
	);
	stop.store(true, Ordering::Relaxed);
	sampler.join().unwrap();
}

#[test]
fn a_mark_wait_lasts_its_whole_timeout() {
	// A wait that returns early must fail here, otherwise a slow commit is reported as a timeout.
	let done_until = DoneUntil::new("done_until".into());
	done_until.register_in_flight(CommitVersion(1));

	let start = Clock::Real.instant();
	done_until.wait_for_mark_timeout(CommitVersion(1), Duration::from_milliseconds(100).unwrap());
	let elapsed = start.elapsed();

	assert!(elapsed.as_millis() >= 100 && elapsed.as_millis() < 200, "Should respect timeout duration");
}
