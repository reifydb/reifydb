// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::sync::atomic::AtomicBool;
use std::{sync::atomic::AtomicUsize, thread, thread::sleep};

#[cfg(reifydb_single_threaded)]
use reifydb_runtime::context::clock::MockClock;
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock};

use super::*;
use crate::multi::done_until::OLD_VERSION_THRESHOLD;

const NUM_TASKS: usize = 50;
const OPS_PER_TASK: usize = 100;

#[test]
fn test_basic() {
	let _done_until = DoneUntil::new("done_until".into());
}

#[test]
fn test_begin_done() {
	let done_until = DoneUntil::new("done_until".into());
	done_until.register_in_flight(CommitVersion(1));
	done_until.register_in_flight(CommitVersion(2));
	done_until.register_in_flight(CommitVersion(3));

	done_until.mark_finished(CommitVersion(1));
	done_until.mark_finished(CommitVersion(2));
	done_until.mark_finished(CommitVersion(3));

	assert_eq!(done_until.done_until().0, 3);
}

#[test]
fn register_in_flight_with_holds_done_until_below_the_acquired_version() {
	let done_until = DoneUntil::new("done_until".into());
	done_until.register_in_flight(CommitVersion(1));
	done_until.register_in_flight(CommitVersion(2));
	done_until.register_in_flight(CommitVersion(3));
	done_until.mark_finished(CommitVersion(1));
	done_until.mark_finished(CommitVersion(2));
	done_until.mark_finished(CommitVersion(3));
	assert_eq!(done_until.done_until().0, 3);

	let acquired = done_until.register_in_flight_with(|| Ok::<_, ()>(CommitVersion(4))).unwrap();
	assert_eq!(acquired.0, 4, "the version computed inside the lock is returned");
	assert!(
		done_until.done_until().0 < 4,
		"a freshly acquired read snapshot must hold the done-until mark below it so its history cannot be evicted"
	);

	done_until.mark_finished(CommitVersion(4));
	assert_eq!(done_until.done_until().0, 4, "the done-until mark advances once the snapshot finishes");
}

#[test]
fn test_done_until() {
	let done_until = DoneUntil::new("done_until".into());
	done_until.shared.done_until.store(1, Ordering::SeqCst);
	assert_eq!(done_until.done_until().0, 1);
}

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

#[test]
fn test_old_version_rejection() {
	let done_until = DoneUntil::new("done_until".into());

	for i in 1..=100 {
		done_until.register_in_flight(CommitVersion(i));
		done_until.mark_finished(CommitVersion(i));
	}

	let reached = done_until.wait_for_mark_timeout(CommitVersion(100), Duration::from_seconds(5).unwrap());
	assert!(reached, "Should have processed all 100 versions");
	let done = done_until.done_until();

	let very_old = done.0.saturating_sub(OLD_VERSION_THRESHOLD + 10);
	let clock = Clock::Real;
	let start = clock.instant();
	done_until.wait_for_mark_timeout(CommitVersion(very_old), Duration::from_seconds(30).unwrap());
	let elapsed = start.elapsed();

	assert!(elapsed.as_millis() < 10, "Old version wait should return immediately");
}

#[test]
fn test_timeout_behavior() {
	let done_until = DoneUntil::new("done_until".into());
	done_until.register_in_flight(CommitVersion(1));

	let clock = Clock::Real;
	let start = clock.instant();
	let result = done_until.wait_for_mark_timeout(CommitVersion(1), Duration::from_milliseconds(100).unwrap());
	let elapsed = start.elapsed();

	assert!(!result, "Should timeout waiting for uncompleted version");
	assert!(elapsed.as_millis() >= 100 && elapsed.as_millis() < 200, "Should respect timeout duration");
}

#[test]
fn test_out_of_order_begin() {
	let done_until = DoneUntil::new("done_until".into());

	done_until.register_in_flight(CommitVersion(3));
	done_until.register_in_flight(CommitVersion(1));
	done_until.register_in_flight(CommitVersion(2));

	done_until.mark_finished(CommitVersion(1));
	done_until.mark_finished(CommitVersion(2));
	done_until.mark_finished(CommitVersion(3));

	let reached = done_until.wait_for_mark_timeout(CommitVersion(3), Duration::from_seconds(5).unwrap());
	assert!(reached, "Timed out waiting for done until to advance to 3");
	assert_eq!(done_until.done_until().0, 3, "Done until should advance to 3");
}

#[test]
fn test_orphaned_done_before_begin() {
	let done_until = DoneUntil::new("done_until".into());

	done_until.mark_finished(CommitVersion(1));
	assert_eq!(done_until.done_until().0, 0);

	done_until.register_in_flight(CommitVersion(1));
	assert_eq!(done_until.done_until().0, 1, "Done until should advance to 1 after begin");
}

#[test]
fn test_mixed_out_of_order() {
	let done_until = DoneUntil::new("done_until".into());

	done_until.register_in_flight(CommitVersion(2));
	done_until.mark_finished(CommitVersion(3));
	done_until.register_in_flight(CommitVersion(1));
	done_until.mark_finished(CommitVersion(1));
	done_until.register_in_flight(CommitVersion(3));
	done_until.mark_finished(CommitVersion(2));

	let reached = done_until.wait_for_mark_timeout(CommitVersion(3), Duration::from_seconds(5).unwrap());
	assert!(reached, "Timed out waiting for done until to advance to 3");
	assert_eq!(done_until.done_until().0, 3, "Done until should advance to 3");
}

#[test]
fn test_notify_on_mark_event_driven() {
	let done_until = Arc::new(DoneUntil::new("notify_on_mark".into()));
	let fired = Arc::new(AtomicUsize::new(0));

	done_until.register_in_flight(CommitVersion(1));

	let f = fired.clone();
	done_until.notify_on_mark(
		CommitVersion(1),
		Box::new(move || {
			f.fetch_add(1, Ordering::SeqCst);
		}),
	);

	assert_eq!(fired.load(Ordering::SeqCst), 0, "callback must not fire before the mark is reached");

	done_until.mark_finished(CommitVersion(1));
	assert_eq!(fired.load(Ordering::SeqCst), 1, "callback fires once when the mark advances");

	let f2 = fired.clone();
	done_until.notify_on_mark(
		CommitVersion(1),
		Box::new(move || {
			f2.fetch_add(1, Ordering::SeqCst);
		}),
	);
	assert_eq!(fired.load(Ordering::SeqCst), 2, "callback fires immediately if the mark is already reached");
}

#[test]
fn fast_path_wait_returns_true_with_zero_timeout_when_mark_reached() {
	let done_until = DoneUntil::new("fast_path".into());
	done_until.register_in_flight(CommitVersion(1));
	done_until.mark_finished(CommitVersion(1));

	let reached = done_until.wait_for_mark_timeout(CommitVersion(1), Duration::from_milliseconds(0).unwrap());
	assert!(reached, "a reached mark must be reported reached even with a zero timeout");
}

#[test]
fn test_notify_callback_reentrancy_no_deadlock() {
	let done_until = Arc::new(DoneUntil::new("reentrant".into()));
	let reentered = Arc::new(AtomicUsize::new(0));

	done_until.register_in_flight(CommitVersion(1));

	let wm = done_until.clone();
	let flag = reentered.clone();
	done_until.notify_on_mark(
		CommitVersion(1),
		Box::new(move || {
			let _ = wm.done_until();
			wm.register_in_flight(CommitVersion(2));
			wm.mark_finished(CommitVersion(2));
			flag.fetch_add(1, Ordering::SeqCst);
		}),
	);

	done_until.mark_finished(CommitVersion(1));

	assert_eq!(reentered.load(Ordering::SeqCst), 1, "re-entrant callback ran to completion");
	assert_eq!(done_until.done_until().0, 2, "re-entrant version advanced done until");
}

#[cfg(not(reifydb_single_threaded))]
fn done_until_with_live_advancer(name: &str) -> (ActorSystem, DoneUntil) {
	let system = ActorSystem::testing(Clock::testing());
	let spawner = system.spawner();
	let done_until = DoneUntil::with_advancer(name.into(), &spawner);
	(system, done_until)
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
fn advancer_notifies_waiter_beyond_inline_budget() {
	let (_system, done_until) = done_until_with_live_advancer("beyond-budget");

	for version in 1..=300 {
		done_until.register_in_flight(CommitVersion(version));
	}
	for version in 2..=300 {
		done_until.mark_finished(CommitVersion(version));
	}
	assert_eq!(done_until.done_until().0, 0, "the done-until mark is blocked on version 1");

	done_until.mark_finished(CommitVersion(1));

	assert!(
		done_until.wait_for_mark_timeout(CommitVersion(300), Duration::from_seconds(5).unwrap()),
		"the advancer must finish what the bounded inline advance left behind"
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
fn callback_reentering_done_until_via_advancer_completes() {
	let (_system, done_until) = done_until_with_live_advancer("reentrant-advancer");
	let done_until = Arc::new(done_until);

	for version in 1..=300 {
		done_until.register_in_flight(CommitVersion(version));
	}
	for version in 2..=300 {
		done_until.mark_finished(CommitVersion(version));
	}

	let wm = done_until.clone();
	let reentered = Arc::new(AtomicUsize::new(0));
	let flag = reentered.clone();
	done_until.notify_on_mark(
		CommitVersion(300),
		Box::new(move || {
			let _ = wm.done_until();
			wm.register_in_flight(CommitVersion(301));
			flag.fetch_add(1, Ordering::SeqCst);
			wm.mark_finished(CommitVersion(301));
		}),
	);

	done_until.mark_finished(CommitVersion(1));

	assert!(
		done_until.wait_for_mark_timeout(CommitVersion(301), Duration::from_seconds(5).unwrap()),
		"the re-entrant callback must complete and its version must advance the done-until mark"
	);
	assert_eq!(reentered.load(Ordering::SeqCst), 1, "callback ran exactly once");
}

#[cfg(reifydb_assertions)]
#[test]
#[should_panic(expected = "leap over the live in-flight")]
fn fiat_advance_over_a_live_in_flight_version_panics_under_assertions() {
	let done_until = DoneUntil::new("advance-tripwire".into());
	done_until.register_in_flight(CommitVersion(5));
	done_until.advance_to(CommitVersion(10));
}

#[test]
fn new_without_advancer_advances_fully_inline() {
	let done_until = DoneUntil::new("inline-only".into());

	for version in 1..=10_000 {
		done_until.register_in_flight(CommitVersion(version));
	}
	for version in (2..=10_000).rev() {
		done_until.mark_finished(CommitVersion(version));
	}
	done_until.mark_finished(CommitVersion(1));

	assert_eq!(
		done_until.done_until().0,
		10_000,
		"the inline path must reach the done-until mark synchronously, before mark_finished returns"
	);
}

#[cfg(not(reifydb_single_threaded))]
#[test]
fn kick_after_system_shutdown_falls_back_inline() {
	let (system, done_until) = done_until_with_live_advancer("post-shutdown");
	system.shutdown();
	let _ = system.join();

	for version in 1..=200 {
		done_until.register_in_flight(CommitVersion(version));
	}
	for version in 2..=200 {
		done_until.mark_finished(CommitVersion(version));
	}
	done_until.mark_finished(CommitVersion(1));

	assert_eq!(
		done_until.done_until().0,
		200,
		"a Closed kick must trigger the synchronous inline drain, not silently stall"
	);
}

#[cfg(not(reifydb_single_threaded))]
#[test]
fn drain_restores_done_until_regardless_of_advancer_progress() {
	let (_system, done_until) = done_until_with_live_advancer("stop-drain");

	for version in 1..=1_000 {
		done_until.register_in_flight(CommitVersion(version));
	}
	for version in 2..=1_000 {
		done_until.mark_finished(CommitVersion(version));
	}

	let waiter = Arc::new(WaiterHandle::new());
	done_until.register_mark_waiter(CommitVersion(1_000), waiter.clone());

	done_until.mark_finished(CommitVersion(1));
	done_until.drain();

	assert_eq!(done_until.done_until().0, 1_000, "drain must reach the true done-until mark before returning");
	assert!(
		waiter.wait_timeout(Duration::from_seconds(5).unwrap()),
		"a waiter pending at drain time must be released"
	);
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

#[cfg(reifydb_single_threaded)]
#[test]
fn with_advancer_is_inline_under_single_threaded() {
	let system = ActorSystem::testing(Clock::Mock(MockClock::from_millis(0)));
	let done_until = DoneUntil::with_advancer("single-threaded".into(), &system.spawner());
	assert!(
		matches!(done_until.advancer, AdvancerHandle::Inline),
		"with_advancer must degrade to the inline configuration under reifydb_single_threaded"
	);
}
