// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	hint::spin_loop,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	thread::spawn,
	time::{Duration, Instant},
};

use crate::sync::mutex::Mutex;

const ROUNDS: u32 = 500;
const HOLD: Duration = Duration::from_micros(200);

#[test]
fn bump_lets_the_parked_waiter_in_on_most_rounds_of_a_busy_holder() {
	// Without a fair hand-off the holder retakes the lock before the woken waiter runs, on most rounds.
	let mutex = Arc::new(Mutex::new(0u32));
	let done = Arc::new(AtomicBool::new(false));
	let mut guard = mutex.lock();
	let waiter = {
		let (mutex, done) = (mutex.clone(), done.clone());
		spawn(move || {
			while !done.load(Ordering::SeqCst) {
				*mutex.lock() += 1;
			}
		})
	};

	let mut yielded = 0;
	for _ in 0..ROUNDS {
		let held = Instant::now();
		while held.elapsed() < HOLD {
			spin_loop();
		}
		let before = *guard;
		guard.bump();
		if *guard > before {
			yielded += 1;
		}
	}
	done.store(true, Ordering::SeqCst);
	drop(guard);
	waiter.join().expect("the waiter must not panic");

	assert!(yielded >= ROUNDS / 2, "the waiter got in on {yielded} of {ROUNDS} rounds");
}

#[test]
fn bump_without_a_waiter_keeps_the_lock_and_the_data() {
	// Without keeping the guard valid across an uncontended bump, the holder's later writes would be lost.
	let mutex = Mutex::new(1u32);
	let mut guard = mutex.lock();

	guard.bump();
	*guard += 1;

	assert!(mutex.try_lock().is_none(), "the holder must still own the lock after a bump");
	drop(guard);
	assert_eq!(*mutex.lock(), 2);
}
