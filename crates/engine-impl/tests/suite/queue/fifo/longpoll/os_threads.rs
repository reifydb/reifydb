// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

#[test]
fn test_a_parked_claim_is_released_by_a_concurrent_insert() {
	// This is the whole point of the step: a worker asks for work with a long budget and gets it
	// the moment somebody enqueues, not when the budget runs out. The 5s budget against a 2s
	// assertion is the discriminator - if the post-commit nudge or the registry breaks, the claim
	// can only come back at 5s (or empty), and both outcomes fail here.
	let t = engine();
	let worker = session(&t);

	let started = Clock::Real.instant();
	let parked = thread::scope(|scope| {
		let handle = scope.spawn(|| claim_wait(&worker, Duration::from_seconds(5).unwrap()));
		thread::sleep(millis(100).to_std());
		t.command("INSERT test::jobs [{ id: 1 }]");
		handle.join().unwrap()
	});
	let elapsed = started.elapsed();

	assert!(parked.error.is_none(), "a woken claim must not fault: {:?}", parked.error);
	assert_eq!(rows(&parked), 1, "the parked worker must receive the item that woke it");
	assert!(
		elapsed < Duration::from_seconds(2).unwrap().to_std(),
		"the claim must return on the wake, not on the {}s budget; took {elapsed:?}",
		5
	);
}

#[test]
fn test_a_claim_that_waits_out_its_budget_returns_zero_rows_as_a_success() {
	// A timeout must be a clean empty result, and the 299ms probe fails a claim that returns early.
	let t = engine();
	let worker = session(&t);
	let clock = t.mock_clock();
	let returned = AtomicBool::new(false);

	let result = thread::scope(|scope| {
		let handle = scope.spawn(|| {
			let result = claim_wait(&worker, millis(300));
			returned.store(true, Ordering::SeqCst);
			result
		});

		await_parked(&t, 1);
		clock.advance_millis(299);
		thread::sleep(millis(50).to_std());
		assert!(
			!returned.load(Ordering::SeqCst),
			"the claim must not return one millisecond short of its budget"
		);

		clock.advance_millis(1);
		handle.join().unwrap()
	});

	assert!(result.error.is_none(), "a timed-out claim must be a clean success: {:?}", result.error);
	assert_eq!(rows(&result), 0);
}

#[test]
fn test_one_insert_wakes_exactly_one_of_two_parked_workers() {
	// Under FIFO the older park must win the item, so LIFO order or wake-all break these assertions.
	let t = engine();
	let first = session(&t);
	let second = session(&t);
	let clock = t.mock_clock();

	thread::scope(|scope| {
		let a = scope.spawn(|| claim_wait(&first, Duration::from_seconds(3).unwrap()));
		await_parked(&t, 1);
		let b = scope.spawn(|| claim_wait(&second, millis(600)));
		await_parked(&t, 2);

		t.command("INSERT test::jobs [{ id: 1 }]");

		assert_eq!(rows(&a.join().unwrap()), 1, "the worker that parked first must be the one woken");
		clock.advance_millis(600);
		assert_eq!(rows(&b.join().unwrap()), 0, "a single item must not stampede the second worker");
	});
}
