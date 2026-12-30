// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread, time::Duration as StdDuration};

use reifydb_catalog_api::interceptor::CatalogCacheInterceptor;
use reifydb_codec::result_set::ResultSet;
use reifydb_core::event::EventBus;
use reifydb_model::{common::CommitVersion, execution::ExecutionResult};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_testing::engine::{TestAdminTransaction, create_test_admin_transaction};
use reifydb_transaction_api::{
	dictionary::DictionaryAllocatorRegistry,
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::{admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction},
};
use reifydb_value::params::Params;

use super::{QueryRun, RunTransaction, Step};
use crate::vm::{executor::Executor, volcano::query::tests::pending::pause_every};

const SETUP: &str = "CREATE NAMESPACE ns; \
	 CREATE TABLE ns::src { n: int32 }; \
	 CREATE TABLE ns::dst { n: int32 }; \
	 CREATE TABLE ns::u { k: int32, w: int32 }; \
	 CREATE TABLE ns::strict { n: int32 }; \
	 INSERT ns::src [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }, { n: 5 }]; \
	 INSERT ns::u [{ k: 1, w: 10 }, { k: 2, w: 20 }, { k: 3, w: 30 }, { k: 4, w: 40 }, { k: 5, w: 50 }]";

const SCRIPT: &str = "INSERT ns::dst FROM ns::src; \
	 UDF f ($x) { FROM ns::u | filter { k == $x } | map { w } }; \
	 FROM ns::dst | sort { n: ASC } | map { n, v: f(n) }";

struct Db {
	executor: Executor,
	multi: MultiTransaction,
	single: SingleTransaction,
	event_bus: EventBus,
	allocators: DictionaryAllocatorRegistry,
	_seed: TestAdminTransaction,
}

impl Db {
	fn new() -> Self {
		// Every txn must share one store, so the seed txn only lends its store handles.
		let mut seed = create_test_admin_transaction();
		let (multi, single, event_bus) = (seed.multi.clone(), seed.single.clone(), seed.event_bus.clone());
		let allocators = seed.dictionary_allocators().unwrap();
		seed.rollback().unwrap();
		let db = Self {
			executor: Executor::testing(),
			multi,
			single,
			event_bus,
			allocators,
			_seed: seed,
		};
		let result = db.run(RunTransaction::Admin(db.admin()), SETUP).run_to_end();
		assert!(result.is_ok(), "setup failed: {:?}", result.error);
		db
	}

	fn interceptors(&self) -> Interceptors {
		// Without the cache fill, later txns never see the committed DDL.
		let mut interceptors = Interceptors::new();
		interceptors.pre_publish.add(Arc::new(CatalogCacheInterceptor::new(&self.executor.catalog)));
		interceptors
	}

	fn context(&self) -> Arc<TransactionContext> {
		Arc::new(TransactionContext::system(self.executor.runtime_context.clone()))
	}

	fn admin(&self) -> AdminTransaction {
		let command = self.multi.begin_command(self.multi.generate_transaction_id()).unwrap();
		let mut txn = AdminTransaction::new(
			command,
			self.single.clone(),
			self.event_bus.clone(),
			self.interceptors(),
			self.context(),
		);
		txn.set_dictionary_allocators(self.allocators.clone());
		txn
	}

	fn command(&self) -> CommandTransaction {
		let command = self.multi.begin_command(self.multi.generate_transaction_id()).unwrap();
		CommandTransaction::new(
			command,
			self.single.clone(),
			self.event_bus.clone(),
			self.interceptors(),
			self.context(),
		)
	}

	fn query(&self) -> QueryTransaction {
		let query = self.multi.begin_query(self.multi.generate_transaction_id()).unwrap();
		QueryTransaction::new(query, self.single.clone(), self.context())
	}

	fn version(&self) -> CommitVersion {
		self.query().version()
	}

	fn run(&self, transaction: RunTransaction, rql: &str) -> QueryRun {
		QueryRun::new(self.executor.clone(), transaction, rql, Params::None)
	}

	fn rows(&self, rql: &str) -> Vec<ResultSet> {
		let result = self.run(RunTransaction::Query(self.query()), rql).run_to_end();
		assert!(result.is_ok(), "{rql}: {:?}", result.error);
		result.result_sets
	}
}

fn drive(run: &mut QueryRun, mut on_wait: impl FnMut()) -> (ExecutionResult, usize) {
	let mut waits = 0;
	loop {
		match run.step() {
			Step::Wait(_) => {
				waits += 1;
				on_wait();
			}
			Step::Done(result) => return (result, waits),
		}
	}
}

fn rows_affected(result: &ExecutionResult) -> Vec<u64> {
	result.metrics.statements.iter().map(|statement| statement.rows_affected).collect()
}

#[test]
fn a_query_run_is_send() {
	// The async shell holds a run across an await, so a run that is not Send could never be spawned.
	fn assert_send<T: Send>() {}
	assert_send::<QueryRun>();
}

#[test]
fn a_command_script_stepped_through_pauses_returns_the_unpaused_result_and_commits_once() {
	// A resume that lost or repeated work would change the result sets or counts, and a commit per step would bump
	// the version twice.
	let plain = Db::new();
	let (unpaused, unpaused_waits) = drive(&mut plain.run(RunTransaction::Command(plain.command()), SCRIPT), || {});
	assert_eq!(unpaused_waits, 0);
	assert!(unpaused.is_ok(), "{:?}", unpaused.error);

	let db = Db::new();
	let before = db.version();
	let pause = pause_every(2);
	let (paused, waits) = drive(&mut db.run(RunTransaction::Command(db.command()), SCRIPT), || {});
	drop(pause);
	assert!(paused.error.is_none(), "{:?}", paused.error);
	assert_eq!(paused.result_sets, unpaused.result_sets);
	assert_eq!(paused.named_system_columns, unpaused.named_system_columns);
	assert_eq!(rows_affected(&paused), rows_affected(&unpaused));
	assert_eq!(rows_affected(&paused)[0], 5);
	assert_eq!(db.version(), CommitVersion(before.0 + 1), "the run must commit exactly once");
	assert_eq!(db.rows("FROM ns::dst")[0].rows.len(), 5);
	assert!(waits >= 10, "only {waits} waits, the script must pause in the insert, the query and the udf bodies");
}

#[test]
fn dropping_a_paused_command_run_mid_insert_rolls_back_every_row() {
	// A dropped run that kept its partial insert would publish rows nobody committed.
	let db = Db::new();
	let before = db.version();
	let pause = pause_every(2);
	let script = "INSERT ns::dst [{ n: 9 }]; INSERT ns::dst FROM ns::src";
	let mut run = db.run(RunTransaction::Command(db.command()), script);
	let mut waits = 0;
	while waits < 3 {
		assert!(
			matches!(run.step(), Step::Wait(_)),
			"the run finished before the second insert was partly drained"
		);
		waits += 1;
	}
	drop(run);
	drop(pause);
	assert_eq!(db.version(), before, "a dropped run must never commit");
	assert!(db.rows("FROM ns::dst").iter().all(|result_set| result_set.rows.is_empty()));
	let next = db.run(RunTransaction::Command(db.command()), "INSERT ns::dst [{ n: 9 }]").run_to_end();
	assert!(next.is_ok(), "the next request must not trip over the dropped run: {:?}", next.error);
	assert_eq!(db.rows("FROM ns::dst")[0].rows.len(), 1);
}

#[test]
fn an_error_after_a_pause_is_returned_in_done_with_the_rql_attached_like_the_sync_path() {
	// A paused run that dropped the rql or changed the error would render a different diagnostic than the sync
	// path.
	let script = "FROM ns::src; INSERT ns::strict [{ n: \"not a number\" }]";
	let plain = Db::new();
	let sync = plain.run(RunTransaction::Command(plain.command()), script).run_to_end();
	let sync_error = sync.error.as_ref().expect("the sync path must fail");

	let db = Db::new();
	let before = db.version();
	let pause = pause_every(1);
	let (paused, waits) = drive(&mut db.run(RunTransaction::Command(db.command()), script), || {});
	drop(pause);
	assert!(waits >= 3, "only {waits} waits before the error");
	let error = paused.error.as_ref().expect("the paused run must fail");
	assert_eq!(error.rql.as_deref(), Some(script));
	assert_eq!(error.code, sync_error.code);
	assert_eq!(error.message, sync_error.message);
	assert!(paused.result_sets.is_empty());
	assert_eq!(rows_affected(&paused), rows_affected(&sync));
	assert_eq!(db.version(), before, "a failed run must not commit");
}

#[test]
fn execute_duration_counts_only_the_busy_time_of_the_steps() {
	// Wall time would charge the caller's wait to the statement, so a slow client would look like a slow query.
	let db = Db::new();
	let nap = StdDuration::from_millis(50);
	let pause = pause_every(1);
	let (result, waits) =
		drive(&mut db.run(RunTransaction::Query(db.query()), "FROM ns::src"), || thread::sleep(nap));
	drop(pause);
	assert!(result.is_ok(), "{:?}", result.error);
	assert!(waits >= 3, "only {waits} waits");
	let slept = nap * waits as u32;
	let busy = result.metrics.statements[0].execute_duration.to_std();
	// The bound is the whole sleep, which a scan of five rows never comes near unless sleeps leak into the sum.
	assert!(busy < slept, "execute duration {busy:?} includes the {slept:?} spent between steps");
}
