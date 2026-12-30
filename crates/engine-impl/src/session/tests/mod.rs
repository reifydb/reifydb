// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	future::Future,
	pin::pin,
	sync::{Arc, Mutex},
	task::{Context, Poll, Waker},
	time::Duration,
};

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog_impl::testing_catalog;
use reifydb_core::util::ioc::IocContainer;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::execution::ExecutionResult;
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::compiler::Compiler;
use reifydb_runtime::{
	context::{
		RuntimeContext,
		clock::Clock,
		spawner::{Spawner, TaskError},
	},
	sleep::{ClockSleeper, Sleep, Sleeper},
};
use reifydb_store_column_api::block_encoding::registry::BlockEncodings;
use reifydb_store_operator::{config::MemoryOnlyConfig, store::memory_only_operator_store};
use reifydb_testing::engine::{TestAdminTransaction, create_test_admin_transaction};
use reifydb_transaction_api::interceptor::factory::InterceptorFactory;
use reifydb_value::{params::Params, value::identity::IdentityId};

use super::{AsyncSession, Session};
use crate::{
	new_engine,
	vm::{
		services::EngineConfig,
		volcano::query::tests::pending::{pause_every, pauses},
	},
};

mod os_threads;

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
	let engine = new_engine(
		multi,
		single,
		event_bus,
		InterceptorFactory::default(),
		testing_catalog(),
		EngineConfig {
			compiler: Compiler::shared,
			runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
			routines,
			block_encodings: BlockEncodings::empty(),
			ioc: IocContainer::new().register(memory_only_operator_store(MemoryOnlyConfig {})),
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
	// A resume through the async shell that lost or repeated nested work would change the result sets.
	let (engine, _seed) = engine();
	let rql = "CALL ns::p(10)";
	let sync = Session::trusted(engine.clone(), IdentityId::root()).query(rql, Params::None);
	assert!(sync.is_ok(), "{:?}", sync.error);
	let (paused, pending) = query_paused(&engine, rql);
	assert!(paused.is_ok(), "{:?}", paused.error);
	assert!(pending >= 3, "only {pending} pauses reached the async shell");
	assert_eq!(paused.result_sets, sync.result_sets);
	assert_eq!(paused.result_sets.last().expect("rows emitted").rows.len(), 5);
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
	assert_eq!(paused.result_sets, sync.result_sets);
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
	assert_eq!(paused.result_sets, sync.result_sets);
	let read = "FROM ns::u | sort { k: ASC }";
	assert_eq!(table(&async_engine, read).result_sets, table(&sync_engine, read).result_sets);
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
	assert_eq!(paused.result_sets, sync.result_sets);
	assert_eq!(table(&async_engine, "FROM ns::t").result_sets, table(&sync_engine, "FROM ns::t").result_sets);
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
