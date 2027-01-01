// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	path::{Path, PathBuf},
	sync::Arc,
};

#[cfg(feature = "profiler")]
use reifydb::sub_metrics::profiler::builder::ProfilerConfigurator;
#[cfg(feature = "column")]
use reifydb::sub_store::subsystem::StorageConfig;
use reifydb::{
	DatabaseOptions, Engine, Memory, MigrationSource, Sqlite, SqliteConfig, WithInterceptorBuilder,
	auth::service::AuthConfigurator, build_database, sub::api::subsystem::SubsystemFactory,
	sub_flow::builder::FlowConfigurator,
};
use reifydb_core::interface::auth::AuthenticationProvider;
use reifydb_engine_api::flow_check::FlowRegistrationCheckRef;
use reifydb_model::interface::catalog::config::ConfigKey;
use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_runtime::{
	context::clock::{Clock, MockClock},
	fatal::FatalConfig,
	io::fs::Fs,
};
use reifydb_sqlite::SqliteTempPathGuard;
#[cfg(feature = "column")]
use reifydb_store_column::store::ColumnStore;
#[cfg(feature = "column")]
use reifydb_store_column_api::block_encoding::registry::BlockEncodingsConfigurator;
use reifydb_transaction_api::{interceptor::builder::InterceptorBuilder, wal::WalConfigurator};
use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, duration::Duration},
};

use super::TestDb;
use crate::{engine::builder::AcceptAnyFlow, run::TestRuntimeConfig, seed::Seeds};

const MOCK_EPOCH_NANOS: i64 = 1_700_000_000_000_000_000;

enum TestClock {
	Mock(DateTime),
	Shared(MockClock),
	Real,
}

pub struct TestDbBuilder {
	clock: TestClock,
	seed: Option<u64>,
	schedule: Option<u64>,
	fatal_armed: bool,
	lifecycle_manual: bool,
	test_pool: Option<usize>,
	options: DatabaseOptions,
}

impl TestDbBuilder {
	pub(crate) fn new() -> Self {
		let mut options = DatabaseOptions::default();
		options.without_metrics();
		Self {
			clock: TestClock::Mock(DateTime::from_nanos(MOCK_EPOCH_NANOS)),
			seed: None,
			schedule: None,
			fatal_armed: false,
			lifecycle_manual: true,
			test_pool: Some(1),
			options,
		}
	}

	pub fn with_metrics(mut self) -> Self {
		self.options.with_metrics();
		self
	}

	pub fn mock_time(mut self, at: DateTime) -> Self {
		self.clock = TestClock::Mock(at);
		self
	}

	pub fn mock_clock(mut self, clock: MockClock) -> Self {
		self.clock = TestClock::Shared(clock);
		self
	}

	pub fn running_clock(mut self) -> Self {
		self.clock = TestClock::Real;
		self
	}

	pub fn seeded(mut self, seed: u64) -> Self {
		self.seed = Some(seed);
		self
	}

	pub fn seeds(mut self, seeds: Seeds) -> Self {
		self.schedule = Some(seeds.schedule);
		self.seeded(seeds.workload)
	}

	pub fn fatal_armed(mut self) -> Self {
		self.fatal_armed = true;
		self
	}

	pub fn test_pool(mut self, threads: usize) -> Self {
		self.test_pool = Some(threads);
		self
	}

	pub fn normal_pools(mut self) -> Self {
		self.test_pool = None;
		self
	}

	pub fn lifecycle_auto(mut self) -> Self {
		self.lifecycle_manual = false;
		self
	}

	pub fn with_fast_shutdown(mut self) -> Self {
		self.options.with_fast_shutdown();
		self
	}

	pub fn without_lifecycle(mut self) -> Self {
		self.options.without_lifecycle();
		self
	}

	pub fn with_wal_fs(mut self, fs: Fs, dir: impl Into<PathBuf>) -> Self {
		self.options.with_wal_fs(fs, dir);
		self
	}

	pub fn with_dependency<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
		self.options.with_dependency(value);
		self
	}

	#[cfg(feature = "column")]
	pub fn with_storage_config(mut self, config: StorageConfig) -> Self {
		self.options.with_storage_config(config);
		self
	}

	#[cfg(feature = "column")]
	pub fn with_column_store(mut self, store: ColumnStore) -> Self {
		self.options.with_column_store(store);
		self
	}

	#[cfg(feature = "column")]
	pub fn with_block_encodings<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(BlockEncodingsConfigurator) -> BlockEncodingsConfigurator + Send + 'static,
	{
		self.options.with_block_encodings(configurator);
		self
	}

	pub fn with_routines<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.options.with_routines(configurator);
		self
	}

	pub fn with_handlers<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.options.with_handlers(configurator);
		self
	}

	#[cfg(reifydb_target = "host")]
	pub fn with_procedure_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.options.with_procedure_dir(dir);
		self
	}

	pub fn with_wasm_procedure_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.options.with_wasm_procedure_dir(dir);
		self
	}

	pub fn with_wasm_function_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.options.with_wasm_function_dir(dir);
		self
	}

	pub fn with_auth<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static,
	{
		self.options.with_auth(configurator);
		self
	}

	pub fn with_wal<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(WalConfigurator) -> WalConfigurator + Send + 'static,
	{
		self.options.with_wal(configurator);
		self
	}

	pub fn with_auth_provider(mut self, provider: impl AuthenticationProvider + 'static) -> Self {
		self.options.with_auth_provider(provider);
		self
	}

	pub fn with_migrations(mut self, source: impl Into<MigrationSource>) -> Self {
		self.options.with_migrations(source);
		self
	}

	pub fn with_config(mut self, key: ConfigKey, value: Value) -> Self {
		self.options.with_config(key, value);
		self
	}

	pub fn with_configs(mut self, configs: impl IntoIterator<Item = (ConfigKey, Value)>) -> Self {
		self.options.with_configs(configs);
		self
	}

	pub fn memory(self) -> TestDb {
		self.try_memory().unwrap()
	}

	pub fn try_memory(self) -> Result<TestDb, ValueError> {
		self.build(Memory::new(), None)
	}

	pub fn sqlite(self, config: SqliteConfig) -> TestDb {
		self.try_sqlite(config).unwrap()
	}

	pub fn try_sqlite(self, config: SqliteConfig) -> Result<TestDb, ValueError> {
		self.build(Sqlite::new(config), None)
	}

	pub fn sqlite_with<F>(self, config: SqliteConfig, engine: F) -> TestDb
	where
		F: FnOnce(Sqlite) -> Sqlite,
	{
		self.build(engine(Sqlite::new(config)), None).unwrap()
	}

	pub fn sqlite_at(self, path: impl AsRef<Path>) -> TestDb {
		self.sqlite(SqliteConfig::new(path))
	}

	pub fn sqlite_memory(self) -> TestDb {
		let (config, guard) = SqliteConfig::in_memory();
		self.build(Sqlite::new(config), Some(guard)).unwrap()
	}

	pub fn runtime_config(&self) -> TestRuntimeConfig {
		let config = TestRuntimeConfig::default().fatal(match self.fatal_armed {
			true => FatalConfig::armed(true),
			false => FatalConfig::disarmed(),
		});
		let config = match self.seed {
			Some(seed) => config.seeded(seed),
			None => config,
		};
		let config = match &self.clock {
			TestClock::Mock(at) => config.clock(Clock::Mock(MockClock::new(
				u64::try_from(at.to_nanos()).expect("mock clock cannot start before the Unix epoch"),
			))),
			TestClock::Shared(clock) => config.clock(Clock::Mock(clock.clone())),
			#[cfg(not(reifydb_dst))]
			TestClock::Real => config.clock(Clock::Real),
			#[cfg(reifydb_dst)]
			TestClock::Real => config.clock(Clock::Mock(MockClock::new(MOCK_EPOCH_NANOS as u64))),
		};
		let config = match self.test_pool {
			Some(threads) => config.test_pool(threads),
			None => config,
		};
		match self.schedule {
			Some(seed) => config.schedule(seed),
			None => config,
		}
	}

	fn build<E: Engine>(mut self, engine: E, guard: Option<SqliteTempPathGuard>) -> Result<TestDb, ValueError> {
		if self.lifecycle_manual {
			self.options.with_config(ConfigKey::LifecycleStartupDelay, Value::Duration(Duration::MAX));
		}
		let runtime = self.runtime_config();
		let db = build_database(engine, Some(runtime), self.options)?;
		Ok(TestDb {
			db,
			_guard: guard,
			held: None,
		})
	}

	pub fn with_flow<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static,
	{
		self.options.with_flow(configurator);
		self
	}

	pub fn without_flow(mut self) -> Self {
		self.options.without_flow();
		self
	}

	pub fn flow_offline(self) -> Self {
		self.without_flow().with_dependency::<FlowRegistrationCheckRef>(Arc::new(AcceptAnyFlow))
	}

	pub fn with_subsystem(mut self, factory: Box<dyn SubsystemFactory>) -> Self {
		self.options.with_subsystem(factory);
		self
	}

	#[cfg(feature = "profiler")]
	pub fn with_profiler<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static,
	{
		self.options.with_profiler(configurator);
		self
	}
}

impl WithInterceptorBuilder for TestDbBuilder {
	fn interceptor_builder_mut(&mut self) -> &mut InterceptorBuilder {
		self.options.interceptor_builder_mut()
	}
}
