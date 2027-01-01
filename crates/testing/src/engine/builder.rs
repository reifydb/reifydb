// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_auth::registry::AuthenticationRegistry;
use reifydb_catalog_impl::{
	bootstrap::{bootstrap_root_namespaces, load_catalog_cache},
	cache::CatalogCache,
	new_catalog,
};
use reifydb_core::{
	commit::queue::{CommitQueue, FlowQueuePosition},
	event::{EventBus, transaction::PostCommitEvent},
	util::ioc::IocContainer,
	wal::{lsn::Lsn, sync::WalMode},
};
use reifydb_engine_api::flow_check::{FlowRegistrationCheck, FlowRegistrationCheckRef};
use reifydb_engine_impl::{new_engine, vm::services::EngineConfig};
use reifydb_model::{
	common::CommitVersion,
	default::{self, wal::SEGMENT_BYTES},
	flow::dag::FlowDag,
	interface::catalog::config::ConfigKey,
};
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::{Routines, RoutinesConfigurator};
use reifydb_rql_compiler::compiler::Compiler;
use reifydb_runtime::{
	Runtime,
	actor::system::ActorSpawner,
	context::{
		RuntimeContext,
		clock::{Clock, MockClock},
		spawner::Spawner,
	},
	pool::PoolConfig,
	sleep::ClockSleeper,
	version_epoch::VersionEpoch,
};
use reifydb_store_column_api::block_encoding::registry::BlockEncodings;
use reifydb_store_multi::{
	MultiStore,
	config::{CommitStoreConfig, MultiStoreConfig},
	store::StandardMultiStore,
};
use reifydb_store_operator::{
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring, OperatorPersistentConfig},
	flush::FlushProbe,
	persistent::PersistentTier,
	store::buffered_disk_operator_store,
};
use reifydb_store_single::{
	SingleStore,
	config::{CommitBufferConfig, SingleStoreConfig},
	tier::commit::buffer::SingleCommitBufferTier,
};
use reifydb_transaction_api::{
	interceptor::factory::InterceptorFactory,
	transaction::admin::AdminTransaction,
	wal::{CheckpointedStore, WalConfigurator, flow_wal},
};
use reifydb_transaction_impl::{
	multi::transaction::{api::MultiStorage, new_multi_transaction},
	single::new_single_transaction,
	wal::{memory_wal_with_mode, nop_wal, replay},
};
use reifydb_value::{byte_size::ByteSize, error::ValueError};

use crate::{
	engine::{TestEngine, TestEngineBuilder},
	run::TestRuntimeConfig,
};

impl TestEngineBuilder {
	pub fn with_github_client_secret(mut self, secret: impl Into<String>) -> Self {
		self.github_client_secret = Some(secret.into());
		self
	}

	pub fn with_routines<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + 'static,
	{
		self.routines = Some(Box::new(configurator));
		self
	}

	pub fn with_wal<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(WalConfigurator) -> WalConfigurator + 'static,
	{
		self.wal = Some(Box::new(configurator));
		self
	}

	pub fn with_commit_queue(mut self) -> Self {
		self.commit_queue = true;
		self
	}

	pub fn normal_pools(mut self) -> Self {
		self.normal_pools = true;
		self
	}

	pub fn without_threads(mut self) -> Self {
		self.without_threads = true;
		self
	}

	pub fn build(self) -> TestEngine {
		let mock_clock = MockClock::from_millis(1000);
		let runtime = make_test_runtime(&mock_clock, self.without_threads, self.normal_pools);
		let spawner = runtime.spawner();
		let clock = runtime.clock().clone();
		let rng = runtime.rng().clone();

		let eventbus = EventBus::new(&spawner);
		let (multi_store, single_store) = if self.without_threads {
			memory_stores(&spawner, &clock)
		} else {
			(MultiStore::testing_memory(), SingleStore::testing_memory())
		};
		let (operator_tier, operator_guard) = PersistentTier::sqlite_in_memory();
		let operator_store = buffered_disk_operator_store(
			BufferedDiskConfig {
				buffer: BufferLimits::default(),
				flush_interval: default::store::OPERATOR_BUFFER_FLUSH_EVERY_TESTING,
				..BufferedDiskConfig::default()
			},
			BufferedDiskWiring {
				persistent: OperatorPersistentConfig::opened(operator_tier),
				spawner: spawner.clone(),
				hooks: FlushProbe::Off,
			},
		);
		let wal_config =
			self.wal.map_or_else(WalConfigurator::new, |configurator| configurator(WalConfigurator::new()))
				.configure();
		let wal_enabled = wal_config.mode != WalMode::Off;
		let wal = if wal_enabled {
			memory_wal_with_mode(clock.clone(), wal_config)
		} else {
			nop_wal(SEGMENT_BYTES)
		}
		.unwrap();
		let single = new_single_transaction(single_store.clone(), eventbus.clone(), wal.clone(), clock.clone());
		let catalog_cache = if self.without_threads {
			CatalogCache::without_threads()
		} else {
			CatalogCache::new()
		};
		let version_epoch = VersionEpoch::new();
		let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));
		let multi = new_multi_transaction(
			multi_store.clone(),
			eventbus.clone(),
			spawner.clone(),
			clock.clone(),
			version_epoch.clone(),
			rng.clone(),
			Arc::new(catalog_cache.clone()),
			wal,
			recovery,
		)
		.unwrap();
		multi_store.set_wal_checkpoint(multi.store_checkpoint(CheckpointedStore::Multi).unwrap());

		let mut ioc = IocContainer::new();
		ioc = ioc.register(catalog_cache.clone());
		ioc = ioc.register(spawner.clone()).register(clock.clone()).register(rng.clone());
		ioc = ioc.register(multi_store.clone());
		ioc = ioc.register(single_store.clone());
		ioc = ioc.register(operator_store.clone());
		ioc = ioc.register(eventbus.clone());

		let runtime_context = RuntimeContext::builder(Spawner::inline())
			.clock(clock.clone())
			.rng(rng.clone())
			.version_epoch(version_epoch.clone())
			.build();
		bootstrap_root_namespaces(&multi, &single, &catalog_cache, &eventbus, &runtime_context)
			.unwrap_or_else(|error| panic!("test engine root namespaces failed to bootstrap: {error}"));
		load_catalog_cache(&multi, &single, &catalog_cache, &runtime_context)
			.unwrap_or_else(|error| panic!("test engine catalog cache failed to load: {error}"));

		let ioc_for_queue = ioc.clone();
		ioc_for_queue.register_service::<FlowRegistrationCheckRef>(Arc::new(AcceptAnyFlow));

		let engine = new_engine(
			multi,
			single.clone(),
			eventbus.clone(),
			InterceptorFactory::default(),
			new_catalog(catalog_cache),
			EngineConfig {
				compiler: Compiler::shared,
				runtime_context: RuntimeContext::builder(Spawner::inline())
					.clock(clock.clone())
					.rng(rng.clone())
					.version_epoch(version_epoch.clone())
					.build(),
				routines: {
					let b = Routines::builder();
					let b = in_process_functions_default(b);
					let b = in_process_procedures_default(b);
					let b = match self.routines {
						Some(configurator) => configurator(b),
						None => b,
					};
					b.configure()
				},
				block_encodings: BlockEncodings::empty(),
				ioc,
				auth_registry: Arc::new(match self.github_client_secret.clone() {
					Some(secret) => AuthenticationRegistry::new(clock.clone(), rng.clone())
						.with_github_client_secret(secret),
					None => AuthenticationRegistry::new(clock.clone(), rng.clone()),
				}),
				sleeper: Arc::new(ClockSleeper::new(clock.clone())),
				#[cfg(not(reifydb_single_threaded))]
				remote_registry: None,
			},
		);

		let queue_seed = (
			engine.multi().current_version().unwrap(),
			engine.multi()
				.wal()
				.cursors()
				.expect("commit log cursors at the queue seed")
				.appended
				.unwrap_or(Lsn::new(0)),
		);
		if self.commit_queue {
			let commit_queue = CommitQueue::new(
				ByteSize::from_bytes(
					engine.multi().config().get_config_uint64(ConfigKey::CommitQueueBytes),
				),
				wal_enabled,
				queue_seed.0,
				engine.multi().config().get_config_uint64(ConfigKey::FlowLookupTrackerEntries) as usize,
				clock.clone(),
			);
			let commit_queue = if self.without_threads {
				commit_queue.without_threads()
			} else {
				commit_queue
			};
			ioc_for_queue.register_service(FlowQueuePosition(commit_queue.position("flow")));
			ioc_for_queue.register_service(commit_queue.clone());
			ioc_for_queue.register_service(flow_wal(engine.multi().commit_wal(), &spawner));
			eventbus.register::<PostCommitEvent, _>(commit_queue);
		}

		TestEngine {
			engine,
			mock_clock,
			queue_seed,
			runtime,
			_operator_guard: operator_guard,
		}
	}
}

pub(crate) struct AcceptAnyFlow;

impl FlowRegistrationCheck for AcceptAnyFlow {
	fn check(&self, _txn: &mut AdminTransaction, _dag: &FlowDag) -> Result<(), ValueError> {
		Ok(())
	}
}

#[inline]
fn memory_stores(spawner: &ActorSpawner, clock: &Clock) -> (MultiStore, SingleStore) {
	let multi = StandardMultiStore::new(MultiStoreConfig {
		commit: CommitStoreConfig {
			storage: Default::default(),
		},
		persistent: None,
		point: None,
		range: None,
		spawner: spawner.clone(),
		clock: clock.clone(),
	})
	.unwrap_or_else(|error| panic!("test engine multi store failed to open: {error}"));
	let single = SingleStore::standard(SingleStoreConfig {
		commit: Some(CommitBufferConfig {
			storage: SingleCommitBufferTier::memory(),
		}),
		persistent: None,
		spawner: spawner.clone(),
		clock: clock.clone(),
	});
	(MultiStore::Standard(multi), single)
}

#[inline]
fn make_test_runtime(mock_clock: &MockClock, without_threads: bool, normal_pools: bool) -> Runtime {
	let config = TestRuntimeConfig::default().seeded(1000).clock(Clock::Mock(mock_clock.clone()));
	if without_threads {
		return Runtime::without_threads(config, mock_clock.clone());
	}
	let config = match normal_pools {
		true => config,
		false => config.test_pool(1),
	};
	let pools = PoolConfig {
		signal_threads: 2,
		storage_threads: 1,
		relief_threads: 1,
		flow_threads: 2,
		subscription_threads: 2,
		maintenance_threads: 1,
		task_threads: 2,
		compute_threads: 2,
		async_threads: 2,
	};
	Runtime::from_config(config, pools)
}
