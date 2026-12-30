// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	future::Future,
	pin::pin,
	task::{Context, Poll, Waker},
	thread,
	time::{Duration, Instant},
};

use reifydb_value::{params::Params, value::identity::IdentityId};

use super::{SCAN, batched, block_on, drive, inline, user_rows};
use crate::{
	engine::EngineInternals,
	session::{AsyncSession, Session},
	vm::volcano::query::tests::pool::{POOL_READ_FAILED, fail_pool_reads, hold_pool_reads, readers},
};

fn block_on_within<F: Future>(future: F, limit: Duration) -> F::Output {
	// A wedged pool or a lost wakeup must fail the test instead of hanging it.
	let deadline = Instant::now() + limit;
	let mut future = pin!(future);
	let mut cx = Context::from_waker(Waker::noop());
	loop {
		if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
			return output;
		}
		assert!(Instant::now() < deadline, "the async query did not finish within {limit:?}");
		thread::yield_now();
	}
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
#[test]
fn a_sealed_scan_through_the_async_session_reads_every_chunk_on_the_pool_and_matches_the_sync_rows() {
	// A read on the polling thread would stall its executor, and a lost or extra read would change rows or count.
	let (engine, _, _seed) = batched();
	let want = inline(&engine);
	let mut requested = 0;
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	drive(&mut run, |run, requests| {
		requested += requests.len();
		run.read_requests();
	});
	let sync = Session::trusted(engine.clone(), IdentityId::root()).query(SCAN, Params::None);
	assert_eq!(user_rows(&sync), want, "the sync session must keep reading inline");
	assert!(readers().is_empty(), "the sync session must never hand reads to the pool");
	let (result, _) = block_on(AsyncSession::trusted(engine, IdentityId::root()).query(SCAN, Params::None));
	assert_eq!(user_rows(&result), want, "pool reads lost, repeated or reordered rows");
	let readers = readers();
	assert_eq!(readers.len(), requested, "every planned chunk read must run on the pool exactly once");
	let poller = thread::current().id();
	assert!(readers.iter().all(|reader| *reader != poller), "a sealed read ran on the polling thread");
}

#[test]
fn a_read_error_on_the_pool_becomes_the_async_query_error() {
	// A pool read error dropped on its way back would return a scan with rows silently missing.
	let (engine, _, _seed) = batched();
	let _fail = fail_pool_reads();
	let session = AsyncSession::trusted(engine, IdentityId::root());
	let result = block_on_within(session.query(SCAN, Params::None), Duration::from_secs(30));
	assert_eq!(result.error.expect("the pool read error must surface").0.code, POOL_READ_FAILED);
	assert!(result.result_sets.is_empty(), "a failed scan must not return partial rows");
}

#[cfg(all(not(reifydb_single_threaded), not(reifydb_dst)))]
#[test]
fn dropping_an_async_query_parked_on_pool_reads_leaves_the_pool_and_engine_serving() {
	// A pool job that panicked on the gone receiver would kill a task thread and hang every later async read.
	let (engine, _, _seed) = batched();
	let want = inline(&engine);
	let session = AsyncSession::trusted(engine.clone(), IdentityId::root());
	let mut cx = Context::from_waker(Waker::noop());
	let hold = hold_pool_reads();
	{
		let mut parked = Box::pin(session.query(SCAN, Params::None));
		assert!(parked.as_mut().poll(&mut cx).is_pending(), "the first poll must park on the pool reads");
	}
	drop(hold);
	for _ in 0..4 {
		let result = block_on_within(session.query(SCAN, Params::None), Duration::from_secs(30));
		assert_eq!(user_rows(&result), want, "a dropped query left the pool or the engine in a stuck state");
	}
	let mut admin = engine.begin_admin(IdentityId::root()).unwrap();
	admin.commit().expect("the dropped query must release its transaction");
}

#[test]
fn an_async_sealed_scan_future_is_send() {
	// Holding the pool reads across an await must not make the query future unspawnable on a threaded executor.
	fn assert_send<T: Send>(_: &T) {}
	let (engine, _, _seed) = batched();
	let session = AsyncSession::trusted(engine, IdentityId::root());
	let future = session.query(SCAN, Params::None);
	assert_send(&future);
}
