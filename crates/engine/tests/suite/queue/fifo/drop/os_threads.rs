// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicBool, Ordering};

use super::*;

#[test]
fn test_a_parked_claim_is_woken_when_the_drop_commits() {
	// A drop must wake parked claims, otherwise they sit out their whole budget on a queue that is gone.
	let t = engine_with_queue(PLAIN);
	let queue = find_queue(&t).id;
	let worker = Session::trusted(t.inner().clone(), TestEngine::identity());
	let clock = t.mock_clock();
	let returned = AtomicBool::new(false);

	let (woken, result) = thread::scope(|scope| {
		let handle = scope.spawn(|| {
			let result = claim_wait(&worker, Duration::from_seconds(300).unwrap());
			returned.store(true, Ordering::SeqCst);
			result
		});

		await_parked(&t, queue);
		t.admin("DROP QUEUE test::jobs");

		let deadline = Clock::Real.instant() + Duration::from_seconds(5).unwrap();
		while !returned.load(Ordering::SeqCst) && Clock::Real.instant() < deadline {
			thread::yield_now();
		}
		let woken = returned.load(Ordering::SeqCst);

		clock.advance_millis(300_000);
		(woken, handle.join().unwrap())
	});

	assert!(woken, "the drop must release the parked claim before its budget runs out");
	let error = format!("{:?}", result.error.expect("a claim on a dropped queue must fault"));
	assert!(error.contains("CA_096"), "{error}");
}
