// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_target = "host")]
use std::path::PathBuf;
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use std::sync::Arc;

use reifydb_auth::service::AuthConfigurator;
use reifydb_core::interface::auth::AuthenticationProvider;
use reifydb_model::{common::CommitVersion, interface::catalog::config::ConfigKey};
use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_runtime::{
	context::{clock::Clock, transaction::TransactionContext},
	pool::PoolConfig,
};
#[cfg(feature = "column")]
use reifydb_store_column_api::block_encoding::registry::BlockEncodingsConfigurator;
#[cfg(not(target_arch = "wasm32"))]
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::tier::{persistent::MultiPersistentTier, point::MultiPointConfig, range::MultiRangeConfig};
use reifydb_store_operator::config::{BufferLimits, BufferedDiskConfig};
#[cfg(feature = "testing")]
use reifydb_store_operator::hooks::OperatorHooks;
use reifydb_sub_api::subsystem::SubsystemFactory;
#[cfg(all(feature = "sub_console", not(reifydb_single_threaded)))]
use reifydb_sub_console::{config::ConsoleConfigurator, factory::ConsoleSubsystemFactory};
#[cfg(feature = "sub_flow")]
use reifydb_sub_flow::builder::FlowConfigurator;
#[cfg(feature = "sub_metric_profiler")]
use reifydb_sub_metrics::profiler::builder::ProfilerConfigurator;
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use reifydb_sub_server::interceptor::RequestInterceptor;
#[cfg(all(feature = "sub_server_graphql", not(reifydb_single_threaded)))]
use reifydb_sub_server_graphql::factory::{GraphqlConfigurator, GraphqlSubsystemFactory};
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
use reifydb_transaction_api::{
	interceptor::builder::InterceptorBuilder,
	wal::{WalConfig, WalConfigurator},
};
use reifydb_transaction_impl::wal::{CommitWalImpl, Recovery, replay};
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
	u32,
	BufferLimits,
	Duration,
	Duration,
	CommitWalImpl,
	Recovery,
);

fn pool_config_from_sources<E: Engine>(
	ctx: &TransactionContext,
	engine: &E,
	overrides: &[(ConfigKey, Value)],
	wal_config: WalConfig,
	clock: &Clock,
) -> Result<PoolConfigSources, ValueError> {
	let multi_commit_store = CommitStore::new();
	let multi_persistent = engine.open_multi_persistent();
	let (saved_through, persisted_high) = match multi_persistent.as_ref() {
		Some(persistent) => (persistent.saved_through()?, persistent.persisted_high_water()?),
		None => (CommitVersion(0), CommitVersion(0)),
	};
	let wal = commit_wal(engine, clock, wal_config, None);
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
		resolved.operator_wal_autocheckpoint,
		resolved.operator_buffer,
		resolved.operator_flush_interval,
		resolved.single_flush_interval,
		wal,
		recovery,
	))
}

#[cfg(feature = "sub_flow")]
use super::options::DatabaseOptions;
use super::{
	Engine, Sqlite, WithInterceptorBuilder, config::ServerRuntimeConfig, startup::resolve_startup_configs,
	traits::WithSubsystem,
};
use crate::{MigrationSource, api::commit_wal};

#[cfg(all(feature = "sub_tracing", feature = "sub_server_otel", not(reifydb_single_threaded)))]
type OtelTracingConfig = (
	Box<dyn FnOnce(OtelConfigurator) -> OtelConfigurator + Send + 'static>,
	Box<dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static>,
);

pub struct ServerBuilder<E: Engine> {
	engine: E,
	runtime_config: Option<ServerRuntimeConfig>,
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
	#[cfg(reifydb_target = "host")]
	procedure_dir: Option<PathBuf>,
	#[cfg(feature = "sub_tracing")]
	tracing_configurator: Option<Box<dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send + 'static>>,
	#[cfg(feature = "sub_metric_profiler")]
	profiler_configurator: Option<Box<dyn FnOnce(ProfilerConfigurator) -> ProfilerConfigurator + Send + 'static>>,
	#[cfg(feature = "sub_flow")]
	options: DatabaseOptions,
	metrics_offline: bool,
	#[cfg(all(feature = "sub_tracing", feature = "sub_server_otel", not(reifydb_single_threaded)))]
	otel_tracing_config: Option<OtelTracingConfig>,
	auth_configurator: Option<Box<dyn FnOnce(AuthConfigurator) -> AuthConfigurator + Send + 'static>>,
	wal_configurator: Option<Box<dyn FnOnce(WalConfigurator) -> WalConfigurator + Send + 'static>>,
	auth_providers: Vec<Box<dyn AuthenticationProvider>>,
	bootstrap_configs: Vec<(ConfigKey, Value)>,
	fast_shutdown: bool,
}

impl<E: Engine> ServerBuilder<E> {
	pub fn new(engine: E) -> Self {
		Self {
			engine,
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
			#[cfg(reifydb_target = "host")]
			procedure_dir: None,
			#[cfg(feature = "sub_tracing")]
			tracing_configurator: None,
			#[cfg(feature = "sub_metric_profiler")]
			profiler_configurator: None,
			#[cfg(feature = "sub_flow")]
			options: DatabaseOptions::default(),
			metrics_offline: false,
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

	pub fn with_runtime_config(mut self, config: ServerRuntimeConfig) -> Self {
		self.runtime_config = Some(config);
		self
	}

	pub fn without_metrics(mut self) -> Self {
		self.metrics_offline = true;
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

	#[cfg(reifydb_target = "host")]
	pub fn with_procedure_dir(mut self, dir: impl Into<PathBuf>) -> Self {
		self.procedure_dir = Some(dir.into());
		self
	}

	#[cfg(all(feature = "sub_server_graphql", not(reifydb_single_threaded)))]
	pub fn with_graphql<F>(mut self, configurator: F) -> Self
	where
		F: FnOnce(GraphqlConfigurator) -> GraphqlConfigurator + Send + 'static,
	{
		let factory = GraphqlSubsystemFactory::new(configurator);
		self.subsystem_factories.push(Box::new(factory));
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
}

impl ServerBuilder<Sqlite> {
	pub fn with_operator_store_config(mut self, config: BufferedDiskConfig) -> Self {
		self.engine = self.engine.with_operator_store_config(config);
		self
	}
}

#[cfg(feature = "testing")]
impl ServerBuilder<Sqlite> {
	pub fn with_operator_hooks(mut self, hooks: OperatorHooks) -> Self {
		self.engine = self.engine.with_operator_hooks(hooks);
		self
	}
}

impl<E: Engine> WithSubsystem for ServerBuilder<E> {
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
		self.profiler_configurator = Some(Box::new(configurator));
		self
	}

	fn with_subsystem(mut self, factory: Box<dyn SubsystemFactory>) -> Self {
		self.subsystem_factories.push(factory);
		self
	}
}

impl<E: Engine> WithInterceptorBuilder for ServerBuilder<E> {
	fn interceptor_builder_mut(&mut self) -> &mut InterceptorBuilder {
		&mut self.interceptors
	}
}
