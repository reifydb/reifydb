// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_dst))]
use std::thread::sleep;
#[cfg(not(reifydb_dst))]
#[allow(clippy::disallowed_types)]
use std::time::Duration as StdDuration;
use std::{
	ops::{Deref, DerefMut},
	sync::Arc,
	thread,
};

use reifydb_catalog_api::catalog::{
	namespace::NamespaceToCreate,
	table::{TableColumnToCreate, TableToCreate},
};
use reifydb_catalog_impl::{cache::CatalogCache, new_catalog};
use reifydb_codec::result_set::ResultSet;
use reifydb_core::{
	commit::queue::{CommitPull, CommitQueue},
	event::EventBus,
	interface::commit::{CommitEntry, CommitLog},
	wal::lsn::Lsn,
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	common::{CommitVersion, TimeSource},
	default::wal::SEGMENT_BYTES,
	interface::catalog::{
		config::ConfigKey,
		id::{durability::Durability, object::NamespaceId},
	},
};
use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_runtime::{
	Runtime,
	actor::system::{ActorSystem, testing::TestingSystem},
	context::{
		RuntimeContext,
		clock::{Clock, MockClock},
		rng::Rng,
		transaction::TransactionContext,
	},
	shutdown::Shutdown,
	version_epoch::VersionEpoch,
};
#[cfg(not(target_arch = "wasm32"))]
use reifydb_sqlite::SqliteTempPathGuard;
use reifydb_store_multi::MultiStore;
use reifydb_store_single::SingleStore;
use reifydb_transaction_api::{
	dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore},
	interceptor::interceptors::Interceptors,
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	transaction::admin::AdminTransaction,
	wal::WalConfigurator,
};
use reifydb_transaction_impl::{
	multi::transaction::{api::MultiStorage, new_multi_transaction},
	single::new_single_transaction,
	wal::{WalCommitLog, nop_wal, replay},
};
use reifydb_value::{
	byte_size::ByteSize,
	fragment::Fragment,
	params::Params,
	value::{Value, constraint::TypeConstraint, identity::IdentityId, value_type::ValueType},
};

pub(crate) mod builder;
pub mod ext;

pub struct TestEngine {
	engine: StandardEngine,
	mock_clock: MockClock,
	queue_seed: (CommitVersion, Lsn),
	runtime: Runtime,
	_operator_guard: SqliteTempPathGuard,
}

impl Drop for TestEngine {
	fn drop(&mut self) {
		let stopped = self.runtime.shutdown();
		let closed = self.engine.operator_state().shutdown();
		if let Err(err) = stopped.and(closed) {
			if thread::panicking() {
				eprintln!("test engine shutdown failed during unwind: {err}");
			} else {
				panic!("test engine shutdown failed: {err}");
			}
		}
	}
}

impl Default for TestEngine {
	fn default() -> Self {
		Self::new()
	}
}

impl TestEngine {
	pub fn new() -> Self {
		Self::builder().with_commit_queue().build()
	}

	pub fn builder() -> TestEngineBuilder {
		TestEngineBuilder::default()
	}

	pub fn admin(&self, rql: &str) -> Vec<ResultSet> {
		let r = self.engine.admin_as(IdentityId::system(), rql, Params::None);
		if let Some(e) = r.error {
			panic!("admin failed: {e:?}\nrql: {rql}")
		}
		r.result_sets
	}

	pub fn command(&self, rql: &str) -> Vec<ResultSet> {
		let r = self.engine.command_as(IdentityId::system(), rql, Params::None);
		if let Some(e) = r.error {
			panic!("command failed: {e:?}\nrql: {rql}")
		}
		r.result_sets
	}

	pub fn query(&self, rql: &str) -> Vec<ResultSet> {
		let r = self.engine.query_as(IdentityId::system(), rql, Params::None);
		if let Some(e) = r.error {
			panic!("query failed: {e:?}\nrql: {rql}")
		}
		r.result_sets
	}

	pub fn command_with_params(&self, rql: &str, params: Params) -> Vec<ResultSet> {
		let r = self.engine.command_as(IdentityId::system(), rql, params);
		if let Some(e) = r.error {
			panic!("command failed: {e:?}\nrql: {rql}")
		}
		r.result_sets
	}

	pub fn command_with_params_err(&self, rql: &str, params: Params) -> String {
		let r = self.engine.command_as(IdentityId::system(), rql, params);
		match r.error {
			Some(e) => format!("{e:?}"),
			None => panic!("Expected error but command succeeded\nrql: {rql}"),
		}
	}

	pub fn set_config(&self, key: ConfigKey, value: Value) {
		let catalog = self.engine.catalog();
		let mut admin = self.engine.begin_admin(IdentityId::system()).unwrap();
		catalog.set_config(&mut admin, key, value).unwrap();
		admin.commit().unwrap();
	}

	pub fn admin_err(&self, rql: &str) -> String {
		let r = self.engine.admin_as(IdentityId::system(), rql, Params::None);
		match r.error {
			Some(e) => format!("{e:?}"),
			None => panic!("Expected error but admin succeeded\nrql: {rql}"),
		}
	}

	pub fn command_err(&self, rql: &str) -> String {
		let r = self.engine.command_as(IdentityId::system(), rql, Params::None);
		match r.error {
			Some(e) => format!("{e:?}"),
			None => panic!("Expected error but command succeeded\nrql: {rql}"),
		}
	}

	pub fn query_err(&self, rql: &str) -> String {
		let r = self.engine.query_as(IdentityId::system(), rql, Params::None);
		match r.error {
			Some(e) => format!("{e:?}"),
			None => panic!("Expected error but query succeeded\nrql: {rql}"),
		}
	}

	pub fn row_count(result_sets: &[ResultSet]) -> usize {
		result_sets.first().map(|f| f.row_count()).unwrap_or(0)
	}

	pub fn identity() -> IdentityId {
		IdentityId::system()
	}

	pub fn inner(&self) -> &StandardEngine {
		&self.engine
	}

	pub fn mock_clock(&self) -> MockClock {
		self.mock_clock.clone()
	}

	pub fn actor_system(&self) -> ActorSystem {
		self.runtime.actor_system()
	}

	pub fn commit_entries(&self) -> Vec<Arc<CommitEntry>> {
		let released = self.await_released();
		let queue = self.engine.ioc().resolve::<CommitQueue>().expect("commit_entries needs with_commit_queue");
		match queue.pull(self.queue_seed.0, released, ByteSize::from_bytes(u64::MAX)) {
			CommitPull::Hit {
				entries,
				..
			} => entries,
			CommitPull::Behind {
				..
			} => {
				WalCommitLog::new(self.engine.multi().wal().clone(), "test-history")
					.read(self.queue_seed, released, ByteSize::from_bytes(u64::MAX))
					.expect("commit entries past the queue cap read the rest from the commit log")
					.entries
			}
		}
	}

	#[cfg(not(reifydb_dst))]
	#[allow(clippy::disallowed_types)]
	pub fn await_released(&self) -> CommitVersion {
		let target = self.engine.current_version().expect("current version");
		#[cfg(all(not(reifydb_single_threaded), not(reifydb_loom)))]
		if !self.actor_system().has_threads() {
			self.actor_system().run_until_idle();
		}
		for _ in 0..400 {
			if self.engine.commit_released() >= target && self.engine.done_until() >= target {
				return target;
			}
			sleep(StdDuration::from_millis(5));
		}
		panic!(
			"the commit queue never released {target:?} within 2s: released={:?}, done_until={:?}",
			self.engine.commit_released(),
			self.engine.done_until()
		)
	}

	#[cfg(reifydb_dst)]
	pub fn await_released(&self) -> CommitVersion {
		let target = self.engine.current_version().expect("current version");
		self.engine.spawner().system().run_until_idle();
		assert!(
			self.engine.commit_released() >= target && self.engine.done_until() >= target,
			"the commit queue did not release {target:?} once the actors went idle: released={:?}, done_until={:?}",
			self.engine.commit_released(),
			self.engine.done_until()
		);
		target
	}
}

impl Deref for TestEngine {
	type Target = StandardEngine;

	fn deref(&self) -> &StandardEngine {
		&self.engine
	}
}

pub trait AsEngine {
	fn engine(&self) -> &StandardEngine;
}

impl AsEngine for StandardEngine {
	fn engine(&self) -> &StandardEngine {
		self
	}
}

impl AsEngine for TestEngine {
	fn engine(&self) -> &StandardEngine {
		self.inner()
	}
}

#[derive(Default)]
pub struct TestEngineBuilder {
	commit_queue: bool,
	routines: Option<Box<dyn FnOnce(RoutinesConfigurator) -> RoutinesConfigurator>>,
	wal: Option<Box<dyn FnOnce(WalConfigurator) -> WalConfigurator>>,
	github_client_secret: Option<String>,
	without_threads: bool,
	normal_pools: bool,
}

pub struct TestAdminTransaction {
	txn: AdminTransaction,
	_scope: TestingSystem,
}

impl Deref for TestAdminTransaction {
	type Target = AdminTransaction;

	fn deref(&self) -> &AdminTransaction {
		&self.txn
	}
}

impl DerefMut for TestAdminTransaction {
	fn deref_mut(&mut self) -> &mut AdminTransaction {
		&mut self.txn
	}
}

pub fn create_test_admin_transaction() -> TestAdminTransaction {
	let multi_store = MultiStore::testing_memory();
	let single_store = SingleStore::testing_memory();

	let actor_system = ActorSystem::testing(harness_actor_clock());
	let spawner = actor_system.spawner();
	let event_bus = EventBus::new(&spawner);
	let wal = nop_wal(SEGMENT_BYTES).unwrap();
	let single = new_single_transaction(
		single_store,
		event_bus.clone(),
		wal.clone(),
		Clock::Mock(MockClock::from_millis(1000)),
	);
	let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));
	let multi = new_multi_transaction(
		multi_store,
		event_bus.clone(),
		spawner,
		Clock::Mock(MockClock::from_millis(1000)),
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(CatalogCache::new()),
		wal,
		recovery,
	)
	.unwrap();

	let dictionary_allocators = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
		Arc::new(TransactionContext::system(multi.runtime_context())),
		single.clone(),
	)));

	let runtime = multi.runtime_context();
	let cmd = multi.begin_command(multi.generate_transaction_id()).unwrap();
	let mut txn = AdminTransaction::new(
		cmd,
		single,
		event_bus,
		Interceptors::new(),
		Arc::new(TransactionContext::system(runtime)),
	);
	txn.set_dictionary_allocators(dictionary_allocators);
	TestAdminTransaction {
		txn,
		_scope: actor_system,
	}
}

pub fn create_test_transactions() -> (MultiTransaction, SingleTransaction, EventBus, RuntimeContext, TestingSystem) {
	let multi_store = MultiStore::testing_memory();
	let single_store = SingleStore::testing_memory();

	let actor_system = ActorSystem::testing(harness_actor_clock());
	let spawner = actor_system.spawner();
	let event_bus = EventBus::new(&spawner);
	let wal = nop_wal(SEGMENT_BYTES).unwrap();
	let single = new_single_transaction(
		single_store,
		event_bus.clone(),
		wal.clone(),
		Clock::Mock(MockClock::from_millis(1000)),
	);
	let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));
	let multi = new_multi_transaction(
		multi_store,
		event_bus.clone(),
		spawner,
		Clock::Mock(MockClock::from_millis(1000)),
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(CatalogCache::new()),
		wal,
		recovery,
	)
	.unwrap();
	let runtime = multi.runtime_context();
	(multi, single, event_bus, runtime, actor_system)
}

pub fn create_test_admin_transaction_with_internal_shape() -> TestAdminTransaction {
	let multi_store = MultiStore::testing_memory();
	let single_store = SingleStore::testing_memory();

	let actor_system = ActorSystem::testing(harness_actor_clock());
	let spawner = actor_system.spawner();
	let event_bus = EventBus::new(&spawner);
	let wal = nop_wal(SEGMENT_BYTES).unwrap();
	let single = new_single_transaction(
		single_store,
		event_bus.clone(),
		wal.clone(),
		Clock::Mock(MockClock::from_millis(1000)),
	);
	let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));
	let multi = new_multi_transaction(
		multi_store,
		event_bus.clone(),
		spawner,
		Clock::Mock(MockClock::from_millis(1000)),
		VersionEpoch::new(),
		Rng::seeded(42),
		Arc::new(CatalogCache::new()),
		wal,
		recovery,
	)
	.unwrap();
	let dictionary_allocators = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
		Arc::new(TransactionContext::system(multi.runtime_context())),
		single.clone(),
	)));

	let runtime = multi.runtime_context();
	let cmd = multi.begin_command(multi.generate_transaction_id()).unwrap();
	let mut result = AdminTransaction::new(
		cmd,
		single.clone(),
		event_bus.clone(),
		Interceptors::new(),
		Arc::new(TransactionContext::system(runtime)),
	);
	result.set_dictionary_allocators(dictionary_allocators);

	let catalog_cache = CatalogCache::new();
	let catalog = new_catalog(catalog_cache);

	let namespace = catalog
		.create_namespace(
			&mut result,
			NamespaceToCreate {
				namespace_fragment: None,
				name: "reifydb".to_string(),
				local_name: "reifydb".to_string(),
				parent_id: NamespaceId::ROOT,
				grpc: None,
				token: None,
			},
		)
		.unwrap();

	catalog.create_table(
		&mut result,
		TableToCreate {
			name: Fragment::internal("flows"),
			namespace: namespace.id(),
			columns: vec![
				TableColumnToCreate {
					name: Fragment::internal("id"),
					fragment: Fragment::None,
					constraint: TypeConstraint::of(ValueType::Int64),
					properties: vec![],
					auto_increment: true,
					dictionary_id: None,
				},
				TableColumnToCreate {
					name: Fragment::internal("data"),
					fragment: Fragment::None,
					constraint: TypeConstraint::of(ValueType::Blob),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
			],
			primary_key_columns: None,
			partition_by: vec![],
			time: TimeSource::Processing,
			durability: Durability::Persistent,
		},
	)
	.unwrap();

	TestAdminTransaction {
		txn: result,
		_scope: actor_system,
	}
}

#[cfg(not(reifydb_dst))]
fn harness_actor_clock() -> Clock {
	Clock::Real
}

#[cfg(reifydb_dst)]
fn harness_actor_clock() -> Clock {
	Clock::Mock(MockClock::from_millis(1000))
}
