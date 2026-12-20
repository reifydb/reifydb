// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	future::Future,
	pin::pin,
	sync::{Arc, Mutex},
	task::{Context, Poll, Waker},
	thread,
	time::Duration,
};

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	execution::ExecutionResult,
	retry::{Backoff, RetryStrategy},
	util::ioc::IocContainer,
};
use reifydb_extension::block_encoding::registry::BlockEncodings;
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::{
	context::{
		RuntimeContext,
		clock::Clock,
		spawner::{Spawner, TaskError},
	},
	sleep::{ClockSleeper, Sleep, Sleeper},
};
use reifydb_store_operator::{config::MemoryOnlyConfig, store::OperatorStore};
use reifydb_test_harness::engine::{TestAdminTransaction, create_test_admin_transaction};
use reifydb_transaction::interceptor::factory::InterceptorFactory;
use reifydb_value::{
	params::Params,
	value::{Value, identity::IdentityId},
};

use super::{AsyncSession, Session};
use crate::{
	engine::StandardEngine,
	vm::{
		services::EngineConfig,
		volcano::query::tests::pending::{pause_every, pauses},
	},
};

const SETUP: &str = "CREATE NAMESPACE ns; \
	 CREATE TABLE ns::src { n: int32 }; \
	 CREATE TABLE ns::u { k: int32, w: int32 }; \
	 INSERT ns::src [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }, { n: 5 }]; \
	 INSERT ns::u [{ k: 1, w: 10 }, { k: 2, w: 20 }, { k: 3, w: 30 }, { k: 4, w: 40 }, { k: 5, w: 50 }]; \
	 CREATE PROCEDURE ns::p { k: int32 } AS { let $f = ($m) { FROM ns::src | map { v: n * $m } }; $f($k) }";

fn engine() -> (StandardEngine, TestAdminTransaction) {
	engine_with(Arc::new(ClockSleeper::new(Clock::Real)))
}

fn engine_with(sleeper: Arc<dyn Sleeper>) -> (StandardEngine, TestAdminTransaction) {
	// Every txn must share one store, so the seed txn only lends its store handles.
	let mut seed = create_test_admin_transaction();
	let (multi, single, event_bus) = (seed.multi.clone(), seed.single.clone(), seed.event_bus.clone());
	seed.rollback().unwrap();
	let routines = in_process_procedures_default(in_process_functions_default(Routines::builder())).configure();
	let engine = StandardEngine::new(
		multi,
		single,
		event_bus,
		InterceptorFactory::default(),
		Catalog::testing(),
		EngineConfig {
			runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
			routines,
			block_encodings: BlockEncodings::empty(),
			ioc: IocContainer::new().register(OperatorStore::memory_only(MemoryOnlyConfig {})),
			auth_registry: Arc::new(AuthenticationRegistry::default()),
			sleeper,
			#[cfg(not(reifydb_single_threaded))]
			remote_registry: None,
		},
	);
	let setup = engine.admin_as(IdentityId::root(), SETUP, Params::None);
	assert!(setup.is_ok(), "setup failed: {:?}", setup.error);
	(engine, seed)
}

fn block_on<F: Future>(future: F) -> (F::Output, u64) {
	let mut future = pin!(future);
	let mut cx = Context::from_waker(Waker::noop());
	let mut pending = 0;
	loop {
		match future.as_mut().poll(&mut cx) {
			Poll::Ready(output) => return (output, pending),
			Poll::Pending => pending += 1,
		}
	}
}

fn query_paused(engine: &StandardEngine, rql: &str) -> (ExecutionResult, u64) {
	let _pause = pause_every(1);
	let session = AsyncSession::trusted(engine.clone(), IdentityId::root());
	let (result, pending) = block_on(session.query(rql, Params::None));
	assert_eq!(pending, pauses(), "every pause must surface as exactly one Pending");
	(result, pending)
}

#[test]
fn an_async_query_future_is_send() {
	// A future that is not Send could never be spawned on a multi-threaded executor.
	fn assert_send<T: Send>(_: &T) {}
	let (engine, _seed) = engine();
	let session = AsyncSession::anonymous(engine);
	let future = session.query("FROM ns::src", Params::None);
	assert_send(&future);
}

#[test]
fn an_async_query_paused_inside_a_function_in_a_procedure_matches_the_sync_result() {
	// A resume through the async shell that lost or repeated nested work would change the frames.
	let (engine, _seed) = engine();
	let rql = "CALL ns::p(10)";
	let sync = Session::trusted(engine.clone(), IdentityId::root()).query(rql, Params::None);
	assert!(sync.is_ok(), "{:?}", sync.error);
	let (paused, pending) = query_paused(&engine, rql);
	assert!(paused.is_ok(), "{:?}", paused.error);
	assert!(pending >= 3, "only {pending} pauses reached the async shell");
	assert_eq!(paused.frames, sync.frames);
	assert_eq!(paused.frames.last().expect("rows emitted").rows.len(), 5);
}

#[test]
fn an_async_query_whose_per_row_udf_body_pauses_matches_the_sync_result() {
	// A pause inside a per-row UDF must resume that call, otherwise rows would be dropped or computed twice.
	let (engine, _seed) = engine();
	let rql = "UDF f ($x) { FROM ns::u | filter { k == $x } | map { w } }; \
		 FROM ns::src | sort { n: ASC } | map { n, v: f(n) }";
	let sync = Session::trusted(engine.clone(), IdentityId::root()).query(rql, Params::None);
	assert!(sync.is_ok(), "{:?}", sync.error);
	let (paused, pending) = query_paused(&engine, rql);
	assert!(paused.is_ok(), "{:?}", paused.error);
	assert!(pending >= 5, "only {pending} pauses reached the async shell");
	assert_eq!(paused.frames, sync.frames);
}

#[derive(Default)]
struct RecordingSleeper(Arc<Mutex<Vec<Duration>>>);

impl RecordingSleeper {
	fn slept(&self) -> Vec<Duration> {
		self.0.lock().unwrap().clone()
	}
}

impl Sleeper for RecordingSleeper {
	fn sleep(&self, duration: Duration) -> Result<Sleep, TaskError> {
		// Must record on await, otherwise a sleep created but never awaited would pass as a backoff.
		let slept = self.0.clone();
		Ok(Box::pin(async move {
			slept.lock().unwrap().push(duration);
			Ok(())
		}))
	}
}

struct ShutdownSleeper;

impl Sleeper for ShutdownSleeper {
	fn sleep(&self, _duration: Duration) -> Result<Sleep, TaskError> {
		// Stands in for a scheduler that stopped, which refuses every new timer.
		Err(TaskError::Shutdown)
	}
}

fn command_paused(engine: &StandardEngine, rql: &str) -> (ExecutionResult, u64) {
	let _pause = pause_every(1);
	let session = AsyncSession::trusted(engine.clone(), IdentityId::root());
	let (result, pending) = block_on(session.command(rql, Params::None));
	assert_eq!(pending, pauses(), "every pause must surface as exactly one Pending");
	(result, pending)
}

fn admin_paused(engine: &StandardEngine, rql: &str) -> (ExecutionResult, u64) {
	let _pause = pause_every(1);
	let session = AsyncSession::trusted(engine.clone(), IdentityId::root());
	let (result, pending) = block_on(session.admin(rql, Params::None));
	assert_eq!(pending, pauses(), "every pause must surface as exactly one Pending");
	(result, pending)
}

fn table(engine: &StandardEngine, rql: &str) -> ExecutionResult {
	let result = Session::trusted(engine.clone(), IdentityId::root()).query(rql, Params::None);
	assert!(result.is_ok(), "{:?}", result.error);
	result
}

#[test]
fn async_command_and_admin_futures_are_send() {
	// A future that is not Send could never be spawned on a multi-threaded executor.
	fn assert_send<T: Send>(_: &T) {}
	let (engine, _seed) = engine();
	let session = AsyncSession::anonymous(engine);
	let command = session.command("DELETE ns::src FILTER { n == 1 }", Params::None);
	assert_send(&command);
	let admin = session.admin("CREATE TABLE ns::t { a: int32 }", Params::None);
	assert_send(&admin);
}

#[test]
fn a_paused_async_command_matches_the_sync_result_and_writes_the_same_rows() {
	// A resumed DML drain that lost or repeated rows would change what the command wrote.
	let rql = "UPDATE ns::u { w: w * 2 } FILTER { k > 2 }";
	let (sync_engine, _sync_seed) = engine();
	let sync = Session::trusted(sync_engine.clone(), IdentityId::root()).command(rql, Params::None);
	assert!(sync.is_ok(), "{:?}", sync.error);
	let (async_engine, _async_seed) = engine();
	let (paused, pending) = command_paused(&async_engine, rql);
	assert!(paused.is_ok(), "{:?}", paused.error);
	assert!(pending >= 3, "only {pending} pauses reached the async shell");
	assert_eq!(paused.frames, sync.frames);
	let read = "FROM ns::u | sort { k: ASC }";
	assert_eq!(table(&async_engine, read).frames, table(&sync_engine, read).frames);
}

#[test]
fn a_paused_async_admin_matches_the_sync_result_and_leaves_the_same_catalog() {
	// An admin run resumed across a pause must keep its DDL and its query in one transaction.
	let rql = "CREATE TABLE ns::t { v: int32 }; INSERT ns::t [{ v: 7 }]; CALL ns::p(3)";
	let (sync_engine, _sync_seed) = engine();
	let sync = Session::trusted(sync_engine.clone(), IdentityId::root()).admin(rql, Params::None);
	assert!(sync.is_ok(), "{:?}", sync.error);
	let (async_engine, _async_seed) = engine();
	let (paused, pending) = admin_paused(&async_engine, rql);
	assert!(paused.is_ok(), "{:?}", paused.error);
	assert!(pending >= 3, "only {pending} pauses reached the async shell");
	assert_eq!(paused.frames, sync.frames);
	assert_eq!(table(&async_engine, "FROM ns::t").frames, table(&sync_engine, "FROM ns::t").frames);
}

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
	assert_eq!(row.frames.last().unwrap().to_rows()[0][0], ("w".to_string(), Value::Int32(111)));
}

#[test]
fn an_async_command_that_fails_without_a_conflict_returns_at_once_without_sleeping() {
	// A non-conflict error is final; sleeping or retrying on it would only delay the same failure.
	let sleeper = Arc::new(RecordingSleeper::default());
	let (engine, _seed) = engine_with(sleeper.clone());
	let session = AsyncSession::trusted(engine, IdentityId::root());
	let (result, _) = block_on(session.command("DELETE ns::missing FILTER { n == 1 }", Params::None));
	assert!(result.is_err());
	assert_ne!(result.error.as_ref().unwrap().code, "TXN_001");
	assert!(sleeper.slept().is_empty());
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
	assert_eq!(row.frames.last().unwrap().to_rows()[0][0], ("w".to_string(), Value::Int32(110)));
}
