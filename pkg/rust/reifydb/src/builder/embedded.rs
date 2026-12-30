// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::PathBuf;

use reifydb_auth::service::AuthConfigurator;
use reifydb_core::interface::auth::AuthenticationProvider;
use reifydb_model::interface::catalog::config::ConfigKey;
use reifydb_routine_abi::registry::RoutinesConfigurator;
#[cfg(feature = "testing")]
use reifydb_runtime::io::fs::Fs;
#[cfg(feature = "column")]
use reifydb_store_column::store::ColumnStore;
#[cfg(feature = "column")]
use reifydb_store_column_api::block_encoding::registry::BlockEncodingsConfigurator;
use reifydb_store_operator::config::BufferedDiskConfig;
#[cfg(feature = "testing")]
use reifydb_store_operator::hooks::OperatorHooks;
use reifydb_sub_api::subsystem::SubsystemFactory;
#[cfg(feature = "sub_flow")]
use reifydb_sub_flow::builder::FlowConfigurator;
#[cfg(feature = "sub_metric_profiler")]
use reifydb_sub_metrics::profiler::builder::ProfilerConfigurator;
#[cfg(feature = "column")]
use reifydb_sub_store::subsystem::StorageConfig;
#[cfg(feature = "sub_tracing")]
use reifydb_sub_tracing::builder::TracingConfigurator;
use reifydb_transaction_api::{interceptor::builder::InterceptorBuilder, wal::WalConfigurator};
use reifydb_value::{error::ValueError, value::Value};

use super::{
	Engine, Sqlite, WithInterceptorBuilder, assemble::build_database, config::EmbeddedRuntimeConfig,
	options::DatabaseOptions, traits::WithSubsystem,
};
use crate::{Database, MigrationSource};

pub struct EmbeddedBuilder<E: Engine> {
	engine: E,
	runtime_config: Option<EmbeddedRuntimeConfig>,
	options: DatabaseOptions,
}

impl<E: Engine> EmbeddedBuilder<E> {
	pub fn new(engine: E) -> Self {
		Self {
			engine,
			runtime_config: None,
			options: DatabaseOptions::default(),
		}
	}

	pub fn with_fast_shutdown(mut self) -> Self {
		self.options.with_fast_shutdown();
		self
	}

	pub fn without_lifecycle(mut self) -> Self {
		self.options.without_lifecycle();
		self
	}

	#[cfg(feature = "testing")]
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

	pub fn with_runtime_config(mut self, config: EmbeddedRuntimeConfig) -> Self {
		self.runtime_config = Some(config);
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

	/// Migrations are recorded in the database on first encounter and applied in registration
	/// order, not name order; already-applied ones are skipped.
	pub fn with_migrations(mut self, source: impl Into<MigrationSource>) -> Self {
		self.options.with_migrations(source);
		self
	}

	/// Overwrites any previously persisted value for this key on every `build()`.
	pub fn with_config(mut self, key: ConfigKey, value: Value) -> Self {
		self.options.with_config(key, value);
		self
	}

	pub fn with_configs(mut self, configs: impl IntoIterator<Item = (ConfigKey, Value)>) -> Self {
		self.options.with_configs(configs);
		self
	}

	pub fn without_metrics(mut self) -> Self {
		self.options.without_metrics();
		self
	}

	pub fn build(self) -> Result<Database, ValueError> {
		build_database(self.engine, self.runtime_config, self.options)
	}
}

impl<E: Engine> WithSubsystem for EmbeddedBuilder<E> {
	#[cfg(feature = "sub_tracing")]
	fn with_tracing<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static,
	{
		self.options.with_tracing(configurator);
		self
	}

	#[cfg(feature = "sub_flow")]
	fn with_flow<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static,
	{
		self.options.with_flow(configurator);
		self
	}

	#[cfg(feature = "sub_flow")]
	fn without_flow(mut self) -> Self {
		self.options.without_flow();
		self
	}

	#[cfg(feature = "sub_metric_profiler")]
	fn with_profiler<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static,
	{
		self.options.with_profiler(configurator);
		self
	}

	fn with_subsystem(mut self, factory: Box<dyn SubsystemFactory>) -> Self {
		self.options.with_subsystem(factory);
		self
	}
}

impl<E: Engine> WithInterceptorBuilder for EmbeddedBuilder<E> {
	fn interceptor_builder_mut(&mut self) -> &mut InterceptorBuilder {
		self.options.interceptor_builder_mut()
	}
}

impl EmbeddedBuilder<Sqlite> {
	pub fn with_operator_store_config(mut self, config: BufferedDiskConfig) -> Self {
		self.engine = self.engine.with_operator_store_config(config);
		self
	}
}

#[cfg(feature = "testing")]
impl EmbeddedBuilder<Sqlite> {
	pub fn with_operator_hooks(mut self, hooks: OperatorHooks) -> Self {
		self.engine = self.engine.with_operator_hooks(hooks);
		self
	}
}
