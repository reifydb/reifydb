// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	future::Future,
	pin::pin,
	sync::Arc,
	task::{Context, Poll, Waker},
};

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{execution::ExecutionResult, util::ioc::IocContainer};
use reifydb_extension::block_encoding::registry::BlockEncodings;
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner};
use reifydb_store_operator::store::OperatorStore;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::interceptor::factory::InterceptorFactory;
use reifydb_value::{params::Params, value::identity::IdentityId};

use super::{AsyncSession, Session};
use crate::{
	engine::StandardEngine,
	vm::{
		services::EngineConfig,
		volcano::query::pending::{pause_every, pauses},
	},
};

const SETUP: &str = "CREATE NAMESPACE ns; \
	 CREATE TABLE ns::src { n: int32 }; \
	 CREATE TABLE ns::u { k: int32, w: int32 }; \
	 INSERT ns::src [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }, { n: 5 }]; \
	 INSERT ns::u [{ k: 1, w: 10 }, { k: 2, w: 20 }, { k: 3, w: 30 }, { k: 4, w: 40 }, { k: 5, w: 50 }]; \
	 CREATE PROCEDURE ns::p { k: int32 } AS { let $f = ($m) { FROM ns::src | map { v: n * $m } }; $f($k) }";

fn engine() -> StandardEngine {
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
			ioc: IocContainer::new().register(OperatorStore::testing_memory()),
			auth_registry: Arc::new(AuthenticationRegistry::default()),
			#[cfg(not(reifydb_single_threaded))]
			remote_registry: None,
		},
	);
	let setup = engine.admin_as(IdentityId::root(), SETUP, Params::None);
	assert!(setup.is_ok(), "setup failed: {:?}", setup.error);
	engine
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
	let session = AsyncSession::anonymous(engine());
	let future = session.query("FROM ns::src", Params::None);
	assert_send(&future);
}

#[test]
fn an_async_query_paused_inside_a_function_in_a_procedure_matches_the_sync_result() {
	// A resume through the async shell that lost or repeated nested work would change the frames.
	let engine = engine();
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
	let engine = engine();
	let rql = "UDF f ($x) { FROM ns::u | filter { k == $x } | map { w } }; \
		 FROM ns::src | sort { n: ASC } | map { n, v: f(n) }";
	let sync = Session::trusted(engine.clone(), IdentityId::root()).query(rql, Params::None);
	assert!(sync.is_ok(), "{:?}", sync.error);
	let (paused, pending) = query_paused(&engine, rql);
	assert!(paused.is_ok(), "{:?}", paused.error);
	assert!(pending >= 5, "only {pending} pauses reached the async shell");
	assert_eq!(paused.frames, sync.frames);
}
