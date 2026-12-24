// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::RefCell;

use reifydb_model::internal;
use reifydb_runtime::{actor::system::ActorSystem, context::clock::Clock};

use super::*;

fn capture() -> (Reply, Arc<Mutex<Option<Result<(), ValueError>>>>) {
	let slot: Arc<Mutex<Option<Result<(), ValueError>>>> = Arc::new(Mutex::new(None));
	let slot_for_reply = slot.clone();
	let reply: Reply = Box::new(move |r| *slot_for_reply.lock() = Some(r));
	(reply, slot)
}

#[test]
fn barrier_acks_ok_only_after_all_workers_succeed() {
	let (reply, slot) = capture();
	let barrier = Arc::new(DispatchBarrier {
		remaining: AtomicUsize::new(2),
		reply: Mutex::new(Some(reply)),
		error: Mutex::new(None),
	});

	barrier.complete_one(Ok(()));
	assert!(slot.lock().is_none(), "the batch must not be acked until every worker has completed");

	barrier.complete_one(Ok(()));
	let outcome = slot.lock().take().expect("the reply fires once the last worker completes");
	assert!(outcome.is_ok(), "a fully successful batch must ack Ok so the checkpoint advances");
}

#[test]
fn barrier_surfaces_err_when_a_worker_fails() {
	let (reply, slot) = capture();
	let barrier = Arc::new(DispatchBarrier {
		remaining: AtomicUsize::new(2),
		reply: Mutex::new(Some(reply)),
		error: Mutex::new(None),
	});

	barrier.complete_one(Err(ValueError(Box::new(internal!("dispatch failed")))));
	barrier.complete_one(Ok(()));

	let outcome = slot.lock().take().expect("the reply fires once the last worker completes");
	assert!(outcome.is_err(), "a failed worker must fail the whole batch so the consumer retries");
}

#[test]
fn a_worker_that_drops_its_done_fails_the_batch_naming_the_worker() {
	let (reply, slot) = capture();
	let barrier = Arc::new(DispatchBarrier {
		remaining: AtomicUsize::new(2),
		reply: Mutex::new(Some(reply)),
		error: Mutex::new(None),
	});
	let system = ActorSystem::testing(Clock::testing());

	drop(WorkerDone::new(barrier.clone(), 0, system.spawner()));
	WorkerDone::new(barrier.clone(), 1, system.spawner()).complete(Ok(()));

	let outcome = slot.lock().take().expect("the reply must fire once the dropped done is accounted for");
	let error = outcome.expect_err("a batch with a dropped done must not ack Ok");
	assert!(
		error.to_string().contains("subscription-worker-0"),
		"the failure must name the worker that dropped its done: {error}"
	);
}

#[test]
fn a_done_dropped_during_shutdown_neither_replies_nor_panics() {
	let (reply, slot) = capture();
	let barrier = Arc::new(DispatchBarrier {
		remaining: AtomicUsize::new(2),
		reply: Mutex::new(Some(reply)),
		error: Mutex::new(None),
	});
	let system = ActorSystem::testing(Clock::testing());
	system.shutdown();

	drop(WorkerDone::new(barrier.clone(), 0, system.spawner()));
	WorkerDone::new(barrier.clone(), 1, system.spawner()).complete(Ok(()));

	assert!(slot.lock().is_none(), "a done dropped during shutdown must not complete the batch");
}

thread_local! {
	pub(crate) static TERMINATE_INTERLOCK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

pub(crate) fn terminate_interlock() {
	if let Some(interlock) = TERMINATE_INTERLOCK.with(|slot| slot.borrow_mut().take()) {
		interlock();
	}
}
