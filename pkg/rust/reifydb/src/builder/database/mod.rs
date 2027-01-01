// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::PathBuf;

use reifydb_auth::service::AuthConfigurator;
use reifydb_catalog_impl::cache::CatalogCache;
use reifydb_core::{
	event::EventBus,
	interface::auth::AuthenticationProvider,
	lifecycle::{coverage::LifecycleCoverage, registry::LifecycleRegistry},
	metrics::registry::MetricsRegistry,
	util::ioc::IocContainer,
};
use reifydb_model::interface::catalog::config::ConfigKey;
use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_runtime::{Runtime, version_epoch::VersionEpoch};
use reifydb_store_api::operator::store::OperatorStore;
#[cfg(feature = "column")]
use reifydb_store_column::store::ColumnStore;
#[cfg(feature = "column")]
use reifydb_store_column_api::block_encoding::registry::BlockEncodingsConfigurator;
use reifydb_store_multi::MultiStore;
use reifydb_store_single::SingleStore;
use reifydb_sub_api::subsystem::SubsystemFactory;
#[cfg(feature = "sub_flow")]
use reifydb_sub_flow::{builder::FlowConfigurator, subsystem::factory::FlowSubsystemFactory};
#[cfg(feature = "sub_metric_profiler")]
use reifydb_sub_metrics::profiler::{builder::ProfilerConfigurator, factory::ProfilerSubsystemFactory};
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use reifydb_sub_server::interceptor::RequestInterceptorChain;
#[cfg(feature = "column")]
use reifydb_sub_store::subsystem::StorageConfig;
#[cfg(feature = "sub_tracing")]
use reifydb_sub_tracing::builder::TracingConfigurator;
#[cfg(feature = "sub_tracing")]
use reifydb_sub_tracing::factory::TracingSubsystemFactory;
use reifydb_transaction_api::{
	interceptor::builder::InterceptorBuilder, multi::transaction::MultiTransaction, single::SingleTransaction,
};
use reifydb_value::value::Value;

use crate::MigrationStatement;

mod build;

pub struct DatabaseBuilder {
	version_epoch: VersionEpoch,
	interceptors: InterceptorBuilder,
	factories: Vec<Box<dyn SubsystemFactory>>,
	ioc: IocContainer,
	runtime: Option<Runtime>,
	routines_configurator: Option<Box<dyn FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static>>,
	handlers_configurator: Option<Box<dyn FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static>>,
	#[cfg(reifydb_target = "host")]
	procedure_dir: Option<PathBuf>,
	wasm_procedure_dir: Option<PathBuf>,
	wasm_function_dir: Option<PathBuf>,
	#[cfg(feature = "column")]
	block_encodings_configurator:
		Option<Box<dyn FnOnce(BlockEncodingsConfigurator) -> BlockEncodingsConfigurator + Send + 'static>>,
	multi_store: Option<MultiStore>,
	single_store: Option<SingleStore>,
	operator_store: Option<OperatorStore>,
	#[cfg(feature = "sub_tracing")]
	tracing_factory: Option<Box<dyn SubsystemFactory>>,
	#[cfg(feature = "sub_flow")]
	flow_factory: Option<Box<dyn SubsystemFactory>>,
	flow_offline: bool,
	metrics_offline: bool,
	metric_objects: bool,
	#[cfg(not(reifydb_single_threaded))]
	task_factory: Option<Box<dyn SubsystemFactory>>,
	auth_configurator: Option<Box<dyn FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static>>,
	auth_providers: Vec<Box<dyn AuthenticationProvider>>,
	migrations: Vec<MigrationStatement>,
	bootstrap_configs: Vec<(ConfigKey, Value)>,
	fast_shutdown: bool,
	lifecycle: bool,
	#[cfg(feature = "column")]
	storage_config: Option<StorageConfig>,
	#[cfg(feature = "column")]
	column_store: Option<ColumnStore>,
	#[cfg(all(feature = "column", reifydb_target = "host"))]
	column_dir: Option<PathBuf>,
}

impl DatabaseBuilder {
	#[allow(unused_mut)]
	pub fn new(
		catalog_cache: CatalogCache,
		multi: MultiTransaction,
		single: SingleTransaction,
		eventbus: EventBus,
		version_epoch: VersionEpoch,
	) -> Self {
		let ioc = IocContainer::new()
			.register(catalog_cache)
			.register(eventbus)
			.register(multi)
			.register(single)
			.register(MetricsRegistry::new())
			.register(LifecycleRegistry::new())
			.register(LifecycleCoverage::new());

		Self {
			version_epoch,
			interceptors: InterceptorBuilder::new(),
			factories: Vec::new(),
			ioc,
			runtime: None,
			routines_configurator: None,
			handlers_configurator: None,
			#[cfg(reifydb_target = "host")]
			procedure_dir: None,
			wasm_procedure_dir: None,
			wasm_function_dir: None,
			#[cfg(feature = "column")]
			block_encodings_configurator: None,
			multi_store: None,
			single_store: None,
			operator_store: None,
			#[cfg(feature = "sub_tracing")]
			tracing_factory: None,
			#[cfg(feature = "sub_flow")]
			flow_factory: None,
			flow_offline: false,
			metrics_offline: false,
			metric_objects: true,
			#[cfg(not(reifydb_single_threaded))]
			task_factory: None,
			auth_configurator: None,
			auth_providers: Vec::new(),
			migrations: Vec::new(),
			bootstrap_configs: Vec::new(),
			fast_shutdown: false,
			lifecycle: true,
			#[cfg(feature = "column")]
			storage_config: None,
			#[cfg(feature = "column")]
			column_store: None,
			#[cfg(all(feature = "column", reifydb_target = "host"))]
			column_dir: None,
		}
	}

	#[cfg(feature = "column")]
	pub fn with_storage_config(mut self, config: StorageConfig) -> Self {
		self.storage_config = Some(config);
		self
	}

	#[cfg(feature = "column")]
	pub fn with_column_store(mut self, store: ColumnStore) -> Self {
		self.column_store = Some(store);
		self
	}

	#[cfg(all(feature = "column", reifydb_target = "host"))]
	pub fn with_column_dir(mut self, dir: Option<PathBuf>) -> Self {
		self.column_dir = dir;
		self
	}

	pub fn with_fast_shutdown(mut self) -> Self {
		self.fast_shutdown = true;
		self
	}

	pub fn without_lifecycle(mut self) -> Self {
		self.lifecycle = false;
		self
	}

	pub fn with_stores(mut self, multi: MultiStore, single: SingleStore, operator: OperatorStore) -> Self {
		self.multi_store = Some(multi);
		self.single_store = Some(single);
		self.operator_store = Some(operator);
		self
	}

	#[cfg(feature = "sub_tracing")]
	pub fn with_tracing<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static,
	{
		self.tracing_factory = Some(Box::new(TracingSubsystemFactory::with_configurator(configurator)));
		self
	}

	#[cfg(feature = "sub_metric_profiler")]
	pub fn with_profiler<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static,
	{
		self.factories.push(Box::new(ProfilerSubsystemFactory::with_configurator(configurator)));
		self
	}

	#[cfg(feature = "sub_flow")]
	pub fn with_flow<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static,
	{
		self.flow_factory = Some(Box::new(FlowSubsystemFactory::with_configurator(configurator)));
		self.flow_offline = false;
		self
	}

	pub fn without_metrics(mut self) -> Self {
		self.metrics_offline = true;
		self
	}

	pub fn without_metric_objects(mut self) -> Self {
		self.metric_objects = false;
		self
	}

	#[cfg(feature = "sub_flow")]
	pub fn without_flow(mut self) -> Self {
		self.flow_factory = None;
		self.flow_offline = true;
		self
	}

	pub fn add_subsystem_factory(mut self, factory: Box<dyn SubsystemFactory>) -> Self {
		self.factories.push(factory);
		self
	}

	pub fn with_dependency<T: Clone + Send + Sync + 'static>(self, value: T) -> Self {
		self.ioc.register_service(value);
		self
	}

	pub fn with_interceptor_builder(mut self, builder: InterceptorBuilder) -> Self {
		self.interceptors = builder;
		self
	}

	#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
	pub fn with_request_interceptor_chain(self, chain: RequestInterceptorChain) -> Self {
		self.ioc.register_service(chain);
		self
	}

	pub fn with_routines_configurator<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.routines_configurator = Some(Box::new(configurator));
		self
	}

	pub fn with_handlers_configurator<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.handlers_configurator = Some(Box::new(configurator));
		self
	}

	#[cfg(reifydb_target = "host")]
	pub fn with_procedure_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.procedure_dir = Some(dir.into());
		self
	}

	pub fn with_wasm_procedure_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.wasm_procedure_dir = Some(dir.into());
		self
	}

	pub fn with_wasm_function_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.wasm_function_dir = Some(dir.into());
		self
	}

	#[cfg(feature = "column")]
	pub fn with_block_encodings<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(BlockEncodingsConfigurator) -> BlockEncodingsConfigurator + Send + 'static,
	{
		self.block_encodings_configurator = Some(Box::new(configurator));
		self
	}

	/// Ownership passes to the `Database`, which shuts the runtime down only after every
	/// subsystem has stopped and before the stores are torn down.
	pub fn with_runtime(mut self, runtime: Runtime) -> Self {
		self.runtime = Some(runtime);
		self
	}

	pub fn with_auth<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static,
	{
		self.auth_configurator = Some(Box::new(configurator));
		self
	}

	pub fn with_auth_provider(self, provider: impl AuthenticationProvider + 'static) -> Self {
		self.with_boxed_auth_provider(Box::new(provider))
	}

	pub(crate) fn with_boxed_auth_provider(mut self, provider: Box<dyn AuthenticationProvider>) -> Self {
		self.auth_providers.push(provider);
		self
	}

	pub fn with_migrations(mut self, migrations: Vec<MigrationStatement>) -> Self {
		self.migrations = migrations;
		self
	}

	/// Overwrites any previously persisted override for this key on every `build()`.
	pub fn with_config(mut self, key: ConfigKey, value: Value) -> Self {
		self.bootstrap_configs.push((key, value));
		self
	}

	pub fn with_configs(mut self, configs: impl IntoIterator<Item = (ConfigKey, Value)>) -> Self {
		self.bootstrap_configs.extend(configs);
		self
	}

	pub fn subsystem_count(&self) -> usize {
		self.factories.len()
	}
}
