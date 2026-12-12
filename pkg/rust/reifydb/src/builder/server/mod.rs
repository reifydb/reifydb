// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
use std::path::PathBuf;
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use std::sync::Arc;

use reifydb_auth::service::AuthConfigurator;
use reifydb_core::{
	common::CommitVersion,
	interface::{auth::AuthenticationProvider, catalog::config::ConfigKey},
};
#[cfg(feature = "column")]
use reifydb_extension::block_encoding::registry::BlockEncodingsConfigurator;
use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_runtime::{
	RuntimeConfig,
	context::{clock::Clock, transaction::TransactionContext},
	pool::PoolConfig,
};
#[cfg(not(target_arch = "wasm32"))]
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::tier::{persistent::MultiPersistentTier, point::MultiPointConfig, range::MultiRangeConfig};
use reifydb_store_operator::{range::OperatorRangeConfig, resident::ResidentLimits};
use reifydb_sub_api::subsystem::SubsystemFactory;
#[cfg(all(feature = "sub_console", not(reifydb_single_threaded)))]
use reifydb_sub_console::{config::ConsoleConfigurator, factory::ConsoleSubsystemFactory};
#[cfg(feature = "sub_flow")]
use reifydb_sub_flow::builder::FlowConfigurator;
#[cfg(feature = "sub_metric_profiler")]
use reifydb_sub_metrics::profiler::builder::ProfilerConfigurator;
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use reifydb_sub_server::interceptor::RequestInterceptor;
#[cfg(all(feature = "sub_server_admin", not(reifydb_single_threaded)))]
use reifydb_sub_server_admin::{config::AdminConfigurator, factory::AdminSubsystemFactory};
#[cfg(all(feature = "sub_server_grpc", not(reifydb_single_threaded)))]
use reifydb_sub_server_grpc::factory::{GrpcConfigurator, GrpcSubsystemFactory};
#[cfg(all(feature = "sub_server_http", not(reifydb_single_threaded)))]
use reifydb_sub_server_http::factory::{HttpConfigurator, HttpSubsystemFactory};
#[cfg(all(feature = "sub_server_otel", not(reifydb_single_threaded)))]
use reifydb_sub_server_otel::{config::OtelConfigurator, factory::OtelSubsystemFactory};
#[cfg(all(feature = "sub_server_ws", not(reifydb_single_threaded)))]
use reifydb_sub_server_ws::factory::{WsConfigurator, WsSubsystemFactory};
#[cfg(feature = "sub_tracing")]
use reifydb_sub_tracing::builder::TracingConfigurator;
use reifydb_transaction::{
	interceptor::builder::InterceptorBuilder,
	wal::{CommitWal, Recovery, WalConfig, WalConfigurator, replay},
};
use reifydb_value::{
	error::ValueError,
	value::{Value, duration::Duration},
};

mod build;

type PoolConfigSources = (
	CommitStore,
	Option<MultiPersistentTier>,
	PoolConfig,
	Option<MultiPointConfig>,
	Option<MultiRangeConfig>,
	Option<OperatorRangeConfig>,
	u32,
	ResidentLimits,
	Duration,
	Duration,
	CommitWal,
	Recovery,
);

fn pool_config_from_sources(
	ctx: &TransactionContext,
	factory: &StorageFactory,
	overrides: &[(ConfigKey, Value)],
	wal_config: WalConfig,
	clock: &Clock,
) -> Result<PoolConfigSources, ValueError> {
	let multi_commit_store = factory.open_multi_commit_store();
	let multi_persistent = factory.open_multi_persistent();
	let (saved_through, persisted_high) = match multi_persistent.as_ref() {
		Some(persistent) => (persistent.saved_through()?, persistent.persisted_high_water()?),
		None => (CommitVersion(0), CommitVersion(0)),
	};
	let wal = commit_wal(factory, clock, wal_config, None);
	let recovery = replay(&wal, &multi_commit_store, saved_through, persisted_high);
	let resolved = resolve_startup_configs(ctx, &multi_commit_store, multi_persistent.as_ref(), overrides)?;
	if let Some(persistent) = multi_persistent.as_ref() {
		persistent.set_checkpoint_threshold(resolved.multi_wal_autocheckpoint);
	}
	Ok((
		multi_commit_store,
		multi_persistent,
		resolved.pools,
		resolved.multi_point,
		resolved.multi_range,
		resolved.operator_range,
		resolved.operator_wal_autocheckpoint,
		resolved.operator_resident,
		resolved.operator_flush_interval,
		resolved.single_flush_interval,
		wal,
		recovery,
	))
}

use super::{WithInterceptorBuilder, startup::resolve_startup_configs, traits::WithSubsystem};
use crate::{
	MigrationSource,
	api::{StorageFactory, commit_wal},
};

#[cfg(all(feature = "sub_tracing", feature = "sub_server_otel", not(reifydb_single_threaded)))]
type OtelTracingConfig = (
	Box<dyn FnOnce(OtelConfigurator) -> OtelConfigurator + Send + 'static>,
	Box<dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static>,
);

pub struct ServerBuilder {
	storage_factory: StorageFactory,
	runtime_config: Option<RuntimeConfig>,
	migrations: Option<MigrationSource>,
	interceptors: InterceptorBuilder,
	#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
	request_interceptors: Vec<Arc<dyn RequestInterceptor>>,
	subsystem_factories: Vec<Box<dyn SubsystemFactory>>,
	#[cfg(all(feature = "sub_console", not(reifydb_single_threaded)))]
	console_factory: Option<Box<dyn SubsystemFactory>>,
	routines_configurator: Option<Box<dyn FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static>>,
	handlers_configurator: Option<Box<dyn FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static>>,
	#[cfg(feature = "column")]
	block_encodings_configurator:
		Option<Box<dyn FnOnce(BlockEncodingsConfigurator) -> BlockEncodingsConfigurator + Send + 'static>>,
	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	procedure_dir: Option<PathBuf>,
	#[cfg(feature = "sub_tracing")]
	tracing_configurator: Option<Box<dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static>>,
	#[cfg(feature = "sub_metric_profiler")]
	profiler_configurator: Option<Box<dyn FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static>>,
	#[cfg(feature = "sub_flow")]
	flow_configurator: Option<Box<dyn FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static>>,
	#[cfg(all(feature = "sub_tracing", feature = "sub_server_otel", not(reifydb_single_threaded)))]
	otel_tracing_config: Option<OtelTracingConfig>,
	auth_configurator: Option<Box<dyn FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static>>,
	wal_configurator: Option<Box<dyn FnOnce(WalConfigurator) -> WalConfigurator + Send + 'static>>,
	auth_providers: Vec<Box<dyn AuthenticationProvider>>,
	bootstrap_configs: Vec<(ConfigKey, Value)>,
	fast_shutdown: bool,
}

impl ServerBuilder {
	pub fn new(storage_factory: StorageFactory) -> Self {
		Self {
			storage_factory,
			runtime_config: None,
			migrations: None,
			interceptors: InterceptorBuilder::new(),
			#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
			request_interceptors: Vec::new(),
			subsystem_factories: Vec::new(),
			#[cfg(all(feature = "sub_console", not(reifydb_single_threaded)))]
			console_factory: None,
			routines_configurator: None,
			handlers_configurator: None,
			#[cfg(feature = "column")]
			block_encodings_configurator: None,
			#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
			procedure_dir: None,
			#[cfg(feature = "sub_tracing")]
			tracing_configurator: None,
			#[cfg(feature = "sub_metric_profiler")]
			profiler_configurator: None,
			#[cfg(feature = "sub_flow")]
			flow_configurator: None,
			#[cfg(all(
				feature = "sub_tracing",
				feature = "sub_server_otel",
				not(reifydb_single_threaded)
			))]
			otel_tracing_config: None,
			auth_configurator: None,
			wal_configurator: None,
			auth_providers: Vec::new(),
			bootstrap_configs: Vec::new(),
			fast_shutdown: false,
		}
	}

	pub fn with_runtime_config(mut self, config: RuntimeConfig) -> Self {
		self.runtime_config = Some(config);
		self
	}

	pub fn with_fast_shutdown(mut self) -> Self {
		self.fast_shutdown = true;
		self
	}

	pub fn with_auth<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static,
	{
		self.auth_configurator = Some(Box::new(configurator));
		self
	}

	pub fn with_wal<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(WalConfigurator) -> WalConfigurator + Send + 'static,
	{
		self.wal_configurator = Some(Box::new(configurator));
		self
	}

	pub fn with_auth_provider(mut self, provider: impl AuthenticationProvider + 'static) -> Self {
		self.auth_providers.push(Box::new(provider));
		self
	}

	pub fn with_migrations(mut self, source: impl Into<MigrationSource>) -> Self {
		self.migrations = Some(source.into());
		self
	}

	/// Overwrites any previously persisted value for this key on every `build()`.
	pub fn with_config(mut self, key: ConfigKey, value: Value) -> Self {
		self.bootstrap_configs.push((key, value));
		self
	}

	pub fn with_configs(mut self, configs: impl IntoIterator<Item = (ConfigKey, Value)>) -> Self {
		self.bootstrap_configs.extend(configs);
		self
	}

	pub fn with_routines<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.routines_configurator = Some(Box::new(configurator));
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

	pub fn with_handlers<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(RoutinesConfigurator) -> RoutinesConfigurator + Send + 'static,
	{
		self.handlers_configurator = Some(Box::new(configurator));
		self
	}

	#[cfg(all(reifydb_target = "host", not(reifydb_dst)))]
	pub fn with_procedure_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.procedure_dir = Some(dir.into());
		self
	}

	#[cfg(all(feature = "sub_server_grpc", not(reifydb_single_threaded)))]
	pub fn with_grpc<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(GrpcConfigurator) -> GrpcConfigurator + Send + 'static,
	{
		let factory = GrpcSubsystemFactory::new(configurator);
		self.subsystem_factories.push(Box::new(factory));
		self
	}

	#[cfg(all(feature = "sub_server_http", not(reifydb_single_threaded)))]
	pub fn with_http<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(HttpConfigurator) -> HttpConfigurator + Send + 'static,
	{
		let factory = HttpSubsystemFactory::new(configurator);
		self.subsystem_factories.push(Box::new(factory));
		self
	}

	#[cfg(all(feature = "sub_server_ws", not(reifydb_single_threaded)))]
	pub fn with_ws<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(WsConfigurator) -> WsConfigurator + Send + 'static,
	{
		let factory = WsSubsystemFactory::new(configurator);
		self.subsystem_factories.push(Box::new(factory));
		self
	}

	#[cfg(all(feature = "sub_console", not(reifydb_single_threaded)))]
	pub fn with_console<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(ConsoleConfigurator) -> ConsoleConfigurator + Send + 'static,
	{
		self.console_factory = Some(Box::new(ConsoleSubsystemFactory::new(configurator)));
		self
	}

	#[cfg(all(feature = "sub_server_otel", not(reifydb_single_threaded)))]
	pub fn with_otel<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(OtelConfigurator) -> OtelConfigurator + Send + 'static,
	{
		let factory = OtelSubsystemFactory::new(configurator);
		self.subsystem_factories.push(Box::new(factory));
		self
	}

	/// Pairs the two subsystems so the OpenTelemetry tracer exists before the tracing
	/// subscriber is initialized; configuring them separately cannot guarantee that order.
	#[cfg(all(feature = "sub_tracing", feature = "sub_server_otel", not(reifydb_single_threaded)))]
	pub fn with_tracing_otel<O, F>(mut self, otel_configurator: O, tracing_configurator: F) -> Self
	where
		O: FnOnce(OtelConfigurator) -> OtelConfigurator + Send + 'static,
		F: FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static,
	{
		self.otel_tracing_config = Some((Box::new(otel_configurator), Box::new(tracing_configurator)));
		self
	}

	/// Interceptors run in registration order for `pre_execute` and in reverse order
	/// for `post_execute`.
	#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
	pub fn with_request_interceptor<I: RequestInterceptor>(mut self, interceptor: I) -> Self {
		self.request_interceptors.push(Arc::new(interceptor));
		self
	}

	#[cfg(all(feature = "sub_server_admin", not(reifydb_single_threaded)))]
	pub fn with_admin<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(AdminConfigurator) -> AdminConfigurator + Send + 'static,
	{
		let factory = AdminSubsystemFactory::new(configurator);
		self.subsystem_factories.push(Box::new(factory));
		self
	}
}

impl WithSubsystem for ServerBuilder {
	#[cfg(feature = "sub_tracing")]
	fn with_tracing<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static,
	{
		self.tracing_configurator = Some(Box::new(configurator));
		self
	}

	#[cfg(feature = "sub_flow")]
	fn with_flow<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(FlowConfigurator) -> FlowConfigurator + Send + 'static,
	{
		self.flow_configurator = Some(Box::new(configurator));
		self
	}

	#[cfg(feature = "sub_metric_profiler")]
	fn with_profiler<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static,
	{
		self.profiler_configurator = Some(Box::new(configurator));
		self
	}

	fn with_subsystem(mut self, factory: Box<dyn SubsystemFactory>) -> Self {
		self.subsystem_factories.push(factory);
		self
	}
}

impl WithInterceptorBuilder for ServerBuilder {
	fn interceptor_builder_mut(&mut self) -> &mut InterceptorBuilder {
		&mut self.interceptors
	}
}
