// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_impl::cache::CatalogCache;
use reifydb_core::wal::sync::WalMode;
#[cfg(feature = "sub_metric_profiler")]
use reifydb_profiler::{
	event::{ProfilerScopeBatchEvent, ProfilerScopeClosedEvent},
	intern::DimInterner,
	layer::ProfilerLayer,
	sink::ProfilerSink,
};
#[cfg(feature = "sub_metric_profiler")]
use reifydb_runtime::sync::rwlock::RwLock;
#[cfg(not(target_arch = "wasm32"))]
use reifydb_runtime::tls::install as install_tls;
use reifydb_runtime::{
	Runtime,
	context::{RuntimeContext, clock::Clock, rng::Rng, spawner::Spawner, transaction::TransactionContext},
	fatal::install as install_fatal,
	version_epoch::VersionEpoch,
};
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use reifydb_sub_metrics::accumulator::StatementMetricsAccumulator;
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use reifydb_sub_metrics::interceptor::RequestMetricsInterceptor;
#[cfg(feature = "sub_metric_profiler")]
use reifydb_sub_metrics::profiler::{
	accumulator::ProfilerAccumulator,
	actor::ProfilerCollectorActor,
	builder::ProfilerConfigurator,
	factory::ProfilerSubsystemFactory,
	instruments::ProfilerInstruments,
	listener::{ProfilerScopeBatchListener, ProfilerScopeClosedListener},
	sink::EventBusSink,
	subsystem::{ProfilerCollector, ProfilerSubsystem},
};
#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
use reifydb_sub_server::interceptor::RequestInterceptorChain;
#[cfg(all(feature = "sub_server_otel", not(reifydb_single_threaded)))]
use reifydb_sub_server_otel::{config::OtelConfigurator, factory::OtelSubsystemFactory, subsystem::OtelSubsystem};
#[cfg(all(feature = "sub_tracing", feature = "sub_metric_profiler"))]
use reifydb_sub_tracing::builder::TracingConfigurator;
use reifydb_transaction_api::wal::WalConfigurator;
use reifydb_value::error::ValueError;
#[cfg(all(feature = "sub_metric_profiler", feature = "sub_tracing"))]
use tracing_subscriber::filter::LevelFilter;

use crate::{
	Database,
	api::transaction,
	builder::{
		DatabaseBuilder, Engine,
		server::{ServerBuilder, pool_config_from_sources},
	},
	system::raise_fd_limit,
};

impl<E: Engine> ServerBuilder<E> {
	#[allow(unused_mut)]
	pub fn build(mut self) -> Result<Database, ValueError> {
		// Servers accept one file descriptor per connection; raise the soft FD
		// limit to the hard limit before any listener is bound so concurrent load
		// does not exhaust it (`accept error: Too many open files`).
		raise_fd_limit();
		let boot_clock = self.runtime_config.as_ref().map_or(Clock::Real, |config| config.clock.clone());
		let boot_ctx = TransactionContext::system(
			RuntimeContext::builder(Spawner::inline())
				.clock(boot_clock.clone())
				.rng(self.runtime_config.as_ref().map_or(Rng::Os, |config| config.rng.fork(b"startup")))
				.version_epoch(VersionEpoch::new())
				.build(),
		);
		let wal_config = self
			.wal_configurator
			.take()
			.map_or_else(WalConfigurator::new, |configurator| configurator(WalConfigurator::new()))
			.configure();

		let (
			multi_commit_store,
			multi_persistent,
			pool_config,
			multi_point_buffer,
			multi_range_buffer,
			operator_wal_autocheckpoint,
			operator_buffer,
			operator_flush_interval,
			single_flush_interval,
			wal,
			recovery,
		) = pool_config_from_sources(&boot_ctx, &self.engine, &self.bootstrap_configs, wal_config, &boot_clock)?;

		let runtime_config = self.runtime_config.unwrap_or_default();
		install_fatal(runtime_config.fatal);
		#[cfg(not(target_arch = "wasm32"))]
		install_tls(runtime_config.tls.clone());
		let runtime = Runtime::from_config(runtime_config, pool_config);

		let spawner = runtime.spawner();
		let clock = runtime.clock().clone();
		let rng = runtime.rng().clone();

		let (multi_store, single_store, operator_store, transaction_single, eventbus) =
			self.engine.create_stores(
				multi_commit_store,
				multi_persistent,
				multi_point_buffer,
				multi_range_buffer,
				operator_wal_autocheckpoint,
				operator_buffer,
				operator_flush_interval,
				single_flush_interval,
				&wal,
				wal_config.mode != WalMode::Off,
				&clock,
				&spawner,
			);
		let catalog_cache = CatalogCache::new();
		let version_epoch = VersionEpoch::new();
		let (multi, single, eventbus) = transaction(
			(multi_store.clone(), single_store.clone(), transaction_single, eventbus),
			spawner.clone(),
			clock.clone(),
			version_epoch.clone(),
			rng,
			Arc::new(catalog_cache.clone()),
			wal,
			recovery,
		);

		let mut database_builder =
			DatabaseBuilder::new(catalog_cache, multi, single, eventbus.clone(), version_epoch)
				.with_interceptor_builder(self.interceptors)
				.with_stores(multi_store, single_store, operator_store);

		#[cfg(feature = "column")]
		if let Some(configurator) = self.block_encodings_configurator {
			database_builder = database_builder.with_block_encodings(configurator);
		}

		if self.fast_shutdown {
			database_builder = database_builder.with_fast_shutdown();
		}

		#[cfg(feature = "sub_metric_profiler")]
		let profiler = self.profiler_configurator.is_some();
		#[cfg(not(feature = "sub_metric_profiler"))]
		let profiler = false;

		#[cfg(all(feature = "sub_server", not(reifydb_single_threaded)))]
		{
			let accumulator = Arc::new(StatementMetricsAccumulator::new());

			let metrics_interceptor =
				RequestMetricsInterceptor::new(eventbus.clone(), accumulator.clone(), Clock::Real);
			self.request_interceptors.push(Arc::new(metrics_interceptor));

			let chain = RequestInterceptorChain::new(self.request_interceptors);
			database_builder = database_builder.with_request_interceptor_chain(chain);

			database_builder = database_builder.with_dependency(accumulator);
		}

		if let Some(configurator) = self.auth_configurator {
			database_builder = database_builder.with_auth(configurator);
		}

		for provider in self.auth_providers {
			database_builder = database_builder.with_boxed_auth_provider(provider);
		}

		if let Some(source) = self.migrations {
			let migrations = source.resolve()?;
			if !migrations.is_empty() {
				database_builder = database_builder.with_migrations(migrations);
			}
		}

		if !self.bootstrap_configs.is_empty() {
			database_builder = database_builder.with_configs(self.bootstrap_configs);
		}

		#[cfg(feature = "sub_metric_profiler")]
		#[allow(unused_variables)]
		let profiler_layer: Option<ProfilerLayer> = if let Some(configurator_fn) = self.profiler_configurator.take() {
			let cfg = configurator_fn(ProfilerConfigurator::new());
			let interner = Arc::new(DimInterner::new());
			let instruments = Arc::new(ProfilerInstruments::new());
			let accumulator = Arc::new(RwLock::new(ProfilerAccumulator::new(
				cfg.accumulator_capacity,
				Arc::new(ProfilerInstruments::new()),
			)));
			let log_window = Arc::new(RwLock::new(ProfilerAccumulator::new(
				cfg.accumulator_capacity,
				Arc::new(ProfilerInstruments::new()),
			)));
			let actor = ProfilerCollectorActor::new(
				Arc::clone(&accumulator),
				Arc::clone(&log_window),
				Arc::clone(&interner),
				Arc::clone(&instruments),
				cfg.accumulator_capacity,
				clock.clone(),
			);
			let collector = ProfilerCollector::spawn(&spawner, actor);
			eventbus.register::<ProfilerScopeClosedEvent, _>(ProfilerScopeClosedListener::new(
				collector.actor_ref().clone(),
				collector.scope(),
			));
			eventbus.register::<ProfilerScopeBatchEvent, _>(ProfilerScopeBatchListener::new(
				collector.actor_ref().clone(),
				collector.scope(),
			));
			let collector = Some(collector);
			let sink: Arc<dyn ProfilerSink> =
				Arc::new(EventBusSink::new(eventbus.clone(), Arc::clone(&instruments)));
			let subsystem = ProfilerSubsystem::new(
				cfg.categories,
				interner,
				log_window,
				instruments,
				sink,
				clock.clone(),
				collector,
			);
			let layer = subsystem.layer();
			database_builder = database_builder
				.add_subsystem_factory(Box::new(ProfilerSubsystemFactory::with_subsystem(subsystem)));
			Some(layer)
		} else {
			None
		};

		if let Some(configurator) = self.routines_configurator {
			database_builder = database_builder.with_routines_configurator(configurator);
		}

		if let Some(configurator) = self.handlers_configurator {
			database_builder = database_builder.with_handlers_configurator(configurator);
		}

		#[cfg(reifydb_target = "host")]
		if let Some(dir) = self.procedure_dir {
			database_builder = database_builder.with_procedure_dir(dir);
		}

		#[cfg(all(feature = "sub_tracing", feature = "sub_server_otel", not(reifydb_single_threaded)))]
		if let Some((otel_configurator, tracing_configurator)) = self.otel_tracing_config {
			use tracing_opentelemetry::layer as otel_layer_fn;

			let otel_config = otel_configurator(OtelConfigurator::new()).configure();
			let otel_subsystem = OtelSubsystem::new(otel_config, runtime.tokio())
				.expect("Failed to start OpenTelemetry subsystem");

			let tracer =
				otel_subsystem.tracer().expect("Tracer not available after starting OtelSubsystem");

			#[cfg(feature = "sub_metric_profiler")]
			let profiler_layer_otel = profiler_layer;
			database_builder = database_builder.with_tracing(move |builder| {
				let otel_layer = otel_layer_fn().with_tracer(tracer);
				let mut b = builder.with_layer(otel_layer);
				#[cfg(feature = "sub_metric_profiler")]
				if let Some(layer) = profiler_layer_otel {
					b = b.with_layer(layer).with_layer_filter(LevelFilter::TRACE);
				}
				tracing_configurator(b)
			});

			let factory = OtelSubsystemFactory::with_subsystem(otel_subsystem);
			database_builder = database_builder.add_subsystem_factory(Box::new(factory));
		} else {
			#[cfg(feature = "sub_tracing")]
			{
				let inner = self.tracing_configurator.unwrap_or_else(|| Box::new(|t| t));
				#[cfg(feature = "sub_metric_profiler")]
				let configurator: Box<
					dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send,
				> = if let Some(layer) = profiler_layer {
					Box::new(move |t| {
						inner(t.with_layer(layer).with_layer_filter(LevelFilter::TRACE))
					})
				} else {
					inner
				};
				#[cfg(not(feature = "sub_metric_profiler"))]
				let configurator = inner;
				database_builder = database_builder.with_tracing(configurator);
			}
		}

		#[cfg(all(
			feature = "sub_tracing",
			not(all(feature = "sub_server_otel", not(reifydb_single_threaded)))
		))]
		{
			let inner = self.tracing_configurator.unwrap_or_else(|| Box::new(|t| t));
			#[cfg(feature = "sub_metric_profiler")]
			let configurator: Box<dyn FnOnce(TracingConfigurator) -> TracingConfigurator + Send> = if let Some(layer) =
				profiler_layer
			{
				Box::new(move |t| inner(t.with_layer(layer).with_layer_filter(LevelFilter::TRACE)))
			} else {
				inner
			};
			#[cfg(not(feature = "sub_metric_profiler"))]
			let configurator = inner;
			database_builder = database_builder.with_tracing(configurator);
		}

		#[cfg(feature = "sub_flow")]
		{
			database_builder = match self.options.flow {
				true => database_builder
					.with_flow(self.options.flow_configurator.unwrap_or_else(|| Box::new(|f| f))),
				false => database_builder.without_flow(),
			};
		}

		if self.metrics_offline {
			database_builder = database_builder.without_metrics();
			if !profiler {
				database_builder = database_builder.without_metric_objects();
			}
		}

		for factory in self.subsystem_factories {
			database_builder = database_builder.add_subsystem_factory(factory);
		}

		#[cfg(all(feature = "sub_console", not(reifydb_single_threaded)))]
		if let Some(factory) = self.console_factory {
			database_builder = database_builder.add_subsystem_factory(factory);
		}

		database_builder = database_builder.with_runtime(runtime);

		database_builder.build()
	}
}
