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
use reifydb_sub_api::subsystem::SubsystemFactory;
#[cfg(feature = "sub_flow")]
use reifydb_sub_flow::builder::FlowConfigurator;
#[cfg(feature = "sub_metric_profiler")]
use reifydb_sub_metrics::profiler::{builder::ProfilerConfigurator, factory::ProfilerSubsystemFactory};
#[cfg(feature = "column")]
use reifydb_sub_store::subsystem::StorageConfig;
#[cfg(feature = "sub_tracing")]
use reifydb_sub_tracing::builder::TracingConfigurator;
use reifydb_transaction_api::{interceptor::builder::InterceptorBuilder, wal::WalConfigurator};
use reifydb_value::{error::ValueError, value::Value};

use super::DatabaseBuilder;
use crate::MigrationSource;

pub struct DatabaseOptions {
	pub(crate) interceptors: InterceptorBuilder,
	pub(crate) subsystem_factories: Vec<Box<dyn SubsystemFactory>>,
	pub(crate) dependencies: Vec<Box<dyn FnOnce(DatabaseBuilder) -> DatabaseBuilder + Send>>,
	pub(crate) routines_configurator:
		Option<Box<dyn FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static>>,
	pub(crate) handlers_configurator:
		Option<Box<dyn FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static>>,
	#[cfg(reifydb_target = "host")]
	pub(crate) procedure_dir: Option<PathBuf>,
	pub(crate) wasm_procedure_dir: Option<PathBuf>,
	pub(crate) wasm_function_dir: Option<PathBuf>,
	#[cfg(feature = "sub_tracing")]
	pub(crate) tracing_configurator:
		Option<Box<dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static>>,
	#[cfg(feature = "sub_flow")]
	pub(crate) flow_configurator: Option<Box<dyn FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static>>,
	#[cfg(feature = "sub_flow")]
	pub(crate) flow: bool,
	pub(crate) metrics: bool,
	pub(crate) profiler: bool,
	pub(crate) auth_configurator: Option<Box<dyn FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static>>,
	pub(crate) wal_configurator: Option<Box<dyn FnOnce(WalConfigurator) -> WalConfigurator + Send + 'static>>,
	pub(crate) auth_providers: Vec<Box<dyn AuthenticationProvider>>,
	pub(crate) migrations: Option<MigrationSource>,
	pub(crate) bootstrap_configs: Vec<(ConfigKey, Value)>,
	pub(crate) fast_shutdown: bool,
	pub(crate) lifecycle: bool,
	#[cfg(feature = "testing")]
	pub(crate) wal_fs: Option<(Fs, PathBuf)>,
}

impl Default for DatabaseOptions {
	fn default() -> Self {
		Self {
			interceptors: InterceptorBuilder::new(),
			subsystem_factories: Vec::new(),
			dependencies: Vec::new(),
			routines_configurator: None,
			handlers_configurator: None,
			#[cfg(reifydb_target = "host")]
			procedure_dir: None,
			wasm_procedure_dir: None,
			wasm_function_dir: None,
			#[cfg(feature = "sub_tracing")]
			tracing_configurator: None,
			#[cfg(feature = "sub_flow")]
			flow_configurator: None,
			#[cfg(feature = "sub_flow")]
			flow: true,
			metrics: true,
			profiler: false,
			auth_configurator: None,
			wal_configurator: None,
			auth_providers: Vec::new(),
			migrations: None,
			bootstrap_configs: Vec::new(),
			fast_shutdown: false,
			lifecycle: true,
			#[cfg(feature = "testing")]
			wal_fs: None,
		}
	}
}

impl DatabaseOptions {
	pub fn with_fast_shutdown(&mut self) {
		self.fast_shutdown = true;
	}

	pub fn without_lifecycle(&mut self) {
		self.lifecycle = false;
	}

	#[cfg(feature = "testing")]
	pub fn with_wal_fs(&mut self, fs: Fs, dir: impl Into<PathBuf>) {
		self.wal_fs = Some((fs, dir.into()));
	}

	pub fn with_dependency<T: Clone + Send + Sync + 'static>(&mut self, value: T) {
		self.dependencies.push(Box::new(move |builder| builder.with_dependency(value)));
	}

	#[cfg(feature = "column")]
	pub fn with_storage_config(&mut self, config: StorageConfig) {
		self.dependencies.push(Box::new(move |builder| builder.with_storage_config(config)));
	}

	#[cfg(feature = "column")]
	pub fn with_column_store(&mut self, store: ColumnStore) {
		self.dependencies.push(Box::new(move |builder| builder.with_column_store(store)));
	}

	#[cfg(feature = "column")]
	pub fn with_block_encodings<F>(&mut self, configurator: F)
	where
		F: FnOnce(BlockEncodingsConfigurator) -> BlockEncodingsConfigurator + Send + 'static,
	{
		self.dependencies.push(Box::new(move |builder| builder.with_block_encodings(configurator)));
	}

	pub fn with_routines<F>(&mut self, configurator: F)
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.routines_configurator = Some(Box::new(configurator));
	}

	pub fn with_handlers<F>(&mut self, configurator: F)
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.handlers_configurator = Some(Box::new(configurator));
	}

	#[cfg(reifydb_target = "host")]
	pub fn with_procedure_dir(&mut self, dir: impl Into<PathBuf>) {
		self.procedure_dir = Some(dir.into());
	}

	pub fn with_wasm_procedure_dir(&mut self, dir: impl Into<PathBuf>) {
		self.wasm_procedure_dir = Some(dir.into());
	}

	pub fn with_wasm_function_dir(&mut self, dir: impl Into<PathBuf>) {
		self.wasm_function_dir = Some(dir.into());
	}

	pub fn with_auth<F>(&mut self, configurator: F)
	where
		F: FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static,
	{
		self.auth_configurator = Some(Box::new(configurator));
	}

	pub fn with_wal<F>(&mut self, configurator: F)
	where
		F: FnOnce(WalConfigurator) -> WalConfigurator + Send + 'static,
	{
		self.wal_configurator = Some(Box::new(configurator));
	}

	pub fn with_auth_provider(&mut self, provider: impl AuthenticationProvider + 'static) {
		self.auth_providers.push(Box::new(provider));
	}

	pub fn with_migrations(&mut self, source: impl Into<MigrationSource>) {
		self.migrations = Some(source.into());
	}

	pub fn with_config(&mut self, key: ConfigKey, value: Value) {
		self.bootstrap_configs.push((key, value));
	}

	pub fn with_configs(&mut self, configs: impl IntoIterator<Item = (ConfigKey, Value)>) {
		self.bootstrap_configs.extend(configs);
	}

	#[cfg(feature = "sub_tracing")]
	pub fn with_tracing<F>(&mut self, configurator: F)
	where
		F: FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static,
	{
		self.tracing_configurator = Some(Box::new(configurator));
	}

	#[cfg(feature = "sub_flow")]
	pub fn with_flow<F>(&mut self, configurator: F)
	where
		F: FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static,
	{
		self.flow_configurator = Some(Box::new(configurator));
		self.flow = true;
	}

	pub fn without_metrics(&mut self) {
		self.metrics = false;
	}

	#[cfg(feature = "testing")]
	pub fn with_metrics(&mut self) {
		self.metrics = true;
	}

	#[cfg(feature = "sub_flow")]
	pub fn without_flow(&mut self) {
		self.flow_configurator = None;
		self.flow = false;
	}

	#[cfg(feature = "sub_metric_profiler")]
	pub fn with_profiler<F>(&mut self, configurator: F)
	where
		F: FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static,
	{
		self.profiler = true;
		self.subsystem_factories.push(Box::new(ProfilerSubsystemFactory::with_configurator(configurator)));
	}

	pub fn with_subsystem(&mut self, factory: Box<dyn SubsystemFactory>) {
		self.subsystem_factories.push(factory);
	}

	pub fn interceptor_builder_mut(&mut self) -> &mut InterceptorBuilder {
		&mut self.interceptors
	}

	pub(crate) fn apply(self, builder: DatabaseBuilder) -> Result<DatabaseBuilder, ValueError> {
		let mut builder = builder;

		for dependency in self.dependencies {
			builder = dependency(builder);
		}

		if self.fast_shutdown {
			builder = builder.with_fast_shutdown();
		}

		if !self.lifecycle {
			builder = builder.without_lifecycle();
		}

		if let Some(configurator) = self.auth_configurator {
			builder = builder.with_auth(configurator);
		}

		for provider in self.auth_providers {
			builder = builder.with_boxed_auth_provider(provider);
		}

		if let Some(configurator) = self.routines_configurator {
			builder = builder.with_routines_configurator(configurator);
		}

		if let Some(configurator) = self.handlers_configurator {
			builder = builder.with_handlers_configurator(configurator);
		}

		#[cfg(reifydb_target = "host")]
		if let Some(dir) = self.procedure_dir {
			builder = builder.with_procedure_dir(dir);
		}

		if let Some(dir) = self.wasm_procedure_dir {
			builder = builder.with_wasm_procedure_dir(dir);
		}

		if let Some(dir) = self.wasm_function_dir {
			builder = builder.with_wasm_function_dir(dir);
		}

		#[cfg(feature = "sub_tracing")]
		{
			let configurator = self.tracing_configurator.unwrap_or_else(|| Box::new(|t| t));
			builder = builder.with_tracing(configurator);
		}

		#[cfg(feature = "sub_flow")]
		{
			builder = match self.flow {
				true => builder.with_flow(self.flow_configurator.unwrap_or_else(|| Box::new(|f| f))),
				false => builder.without_flow(),
			};
		}

		if !self.metrics {
			builder = builder.without_metrics();
			if !self.profiler {
				builder = builder.without_metric_objects();
			}
		}

		for factory in self.subsystem_factories {
			builder = builder.add_subsystem_factory(factory);
		}

		if let Some(source) = self.migrations {
			let migrations = source.resolve()?;
			if !migrations.is_empty() {
				builder = builder.with_migrations(migrations);
			}
		}

		if !self.bootstrap_configs.is_empty() {
			builder = builder.with_configs(self.bootstrap_configs);
		}

		Ok(builder)
	}
}
