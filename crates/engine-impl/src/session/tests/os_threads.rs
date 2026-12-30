// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use reifydb_core::retry::{Backoff, RetryStrategy};
use reifydb_value::value::Value;

use super::*;

#[test]
fn an_async_command_that_conflicts_retries_after_the_policy_backoff_from_the_sleeper() {
	// Without the retry the commit conflict would reach the caller; without the sleeper it would retry hot.
	let sleeper = Arc::new(RecordingSleeper::default());
	let (engine, _seed) = engine_with(sleeper.clone());
	let _pause = pause_every(1);
	let session = AsyncSession::trusted(engine.clone(), IdentityId::root());
	let mut future = pin!(session.command("UPDATE ns::u { w: w + 1 } FILTER { k == 1 }", Params::None));
	let mut cx = Context::from_waker(Waker::noop());
	let mut pending = 0;
	let result = loop {
		match future.as_mut().poll(&mut cx) {
			Poll::Ready(result) => break result,
			Poll::Pending => pending += 1,
		}
		if pending == 1 {
			let other = engine.clone();
			let rival = thread::spawn(move || {
				Session::trusted(other, IdentityId::root())
					.command("UPDATE ns::u { w: w + 100 } FILTER { k == 1 }", Params::None)
			})
			.join()
			.unwrap();
			assert!(rival.is_ok(), "{:?}", rival.error);
		}
	};
	assert!(result.is_ok(), "{:?}", result.error);
	assert_eq!(pending, pauses(), "every pause must surface as exactly one Pending");
	let slept = sleeper.slept();
	assert_eq!(slept.len(), 1, "one conflict must cost exactly one backoff");
	let RetryStrategy {
		backoff: Backoff::ExponentialJitter {
			base,
			..
		},
		..
	} = RetryStrategy::default();
	assert!(slept[0] <= base.to_std(), "first backoff {:?} exceeds the policy cap {:?}", slept[0], base);
	let row = table(&engine, "FROM ns::u | filter { k == 1 } | map { w }");
	assert_eq!(row.result_sets.last().unwrap().to_rows()[0][0], ("w".to_string(), Value::Int32(111)));
}

#[test]
fn an_async_command_whose_backoff_the_stopped_scheduler_refuses_fails_with_shutdown_instead_of_hanging() {
	// A refused backoff that was ignored would await a timer that never fires and hang the retry forever.
	let (engine, _seed) = engine_with(Arc::new(ShutdownSleeper));
	let _pause = pause_every(1);
	let session = AsyncSession::trusted(engine.clone(), IdentityId::root());
	let mut future = pin!(session.command("UPDATE ns::u { w: w + 1 } FILTER { k == 1 }", Params::None));
	let mut cx = Context::from_waker(Waker::noop());
	let mut pending = 0;
	let result = loop {
		match future.as_mut().poll(&mut cx) {
			Poll::Ready(result) => break result,
			Poll::Pending => pending += 1,
		}
		if pending == 1 {
			let other = engine.clone();
			let rival = thread::spawn(move || {
				Session::trusted(other, IdentityId::root())
					.command("UPDATE ns::u { w: w + 100 } FILTER { k == 1 }", Params::None)
			})
			.join()
			.unwrap();
			assert!(rival.is_ok(), "{:?}", rival.error);
		}
		assert!(pending < 10_000, "the retry never finished after its backoff was refused");
	};
	assert_eq!(result.error.expect("a refused backoff must fail the command").0.code, "SHUTDOWN");
	let row = table(&engine, "FROM ns::u | filter { k == 1 } | map { w }");
	// Only the rival's write may land; the refused retry must not run again.
	assert_eq!(row.result_sets.last().unwrap().to_rows()[0][0], ("w".to_string(), Value::Int32(110)));
}
