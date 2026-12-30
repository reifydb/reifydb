// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use reifydb_engine_api::queue::lookup::find_queue_id;
use reifydb_engine_impl::session::Session;
use reifydb_model::{execution::ExecutionResult, interface::catalog::id::buffer::QueueId};
use reifydb_runtime::context::clock::Clock;
use reifydb_testing::engine::TestEngine;
use reifydb_value::value::{duration::Duration, queue::claim_count::ClaimCount};

mod os_threads;

const QUEUE: &str = "CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }";

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(QUEUE);
	t
}

fn session(t: &TestEngine) -> Session {
	Session::trusted(t.inner().clone(), TestEngine::identity())
}

fn millis(value: i64) -> Duration {
	Duration::from_milliseconds(value).unwrap()
}

fn rows(result: &ExecutionResult) -> usize {
	result.result_sets.iter().map(|result_set| result_set.row_count()).sum()
}

fn claim_wait(session: &Session, wait_for: Duration) -> ExecutionResult {
	session.claim_wait("test::jobs", "w1", ClaimCount::new(10), Duration::from_seconds(30).unwrap(), wait_for)
}

fn queue_id(t: &TestEngine) -> QueueId {
	find_queue_id(t.inner(), TestEngine::identity(), "test::jobs").expect("the queue must exist")
}

fn await_parked(t: &TestEngine, count: usize) {
	// Advancing before the worker is on the registry expires the budget before it ever parks.
	let registry = t.inner().queue_wake();
	let queue = queue_id(t);
	let deadline = Clock::Real.instant() + Duration::from_seconds(5).unwrap();

	while registry.parked(queue) < count {
		assert!(Clock::Real.instant() < deadline, "{count} worker(s) never parked");
		thread::yield_now();
	}
}

#[test]
fn test_a_zero_budget_claim_never_parks() {
	// wait_for = 0 is the non-blocking contract every existing caller relies on. Parking here
	// would turn a poll into a stall.
	let t = engine();
	let worker = session(&t);

	let started = Clock::Real.instant();
	let result = claim_wait(&worker, Duration::zero());

	assert!(result.error.is_none());
	assert_eq!(rows(&result), 0);
	assert!(started.elapsed() < millis(200).to_std(), "a zero budget must not park at all");
}

#[test]
fn test_a_claim_finds_work_that_is_already_waiting_without_parking() {
	// The loop scans before it waits. If it parked first, an item enqueued before the call would
	// sit until some later insert nudged it, which is the lost-wakeup bug in its most visible form.
	let t = engine();
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }]");
	let worker = session(&t);

	let started = Clock::Real.instant();
	let result = claim_wait(&worker, Duration::from_seconds(30).unwrap());

	assert_eq!(rows(&result), 2, "both waiting items must come back on the first scan");
	assert!(started.elapsed() < millis(500).to_std(), "existing work must not wait for a nudge");
}

#[test]
fn test_an_unknown_queue_faults_instead_of_parking() {
	// Parking on a nonexistent queue would hide a typo behind a full wait budget. The procedure's
	// own not-found error must surface immediately.
	let t = engine();
	let worker = session(&t);

	let started = Clock::Real.instant();
	let result = worker.claim_wait(
		"test::missing",
		"w1",
		ClaimCount::new(1),
		Duration::from_seconds(30).unwrap(),
		Duration::from_seconds(30).unwrap(),
	);

	assert!(result.error.is_some(), "an unknown queue must fault");
	assert!(started.elapsed() < millis(500).to_std(), "an error must not be delayed by the budget");
}
