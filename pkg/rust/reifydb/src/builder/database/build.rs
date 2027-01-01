// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_auth::{
	AuthVersion,
	registry::AuthenticationRegistry,
	service::{AuthConfigurator, AuthService, AuthServiceConfig},
};
use reifydb_catalog_impl::{
	CatalogVersion,
	bootstrap::{
		apply_bootstrap_configs, bootstrap_system_objects, bootstrap_system_objects_without_metrics,
		load_catalog_cache, seed_bootstrap_configs,
	},
	cache::CatalogCache,
	new_catalog,
	system::SystemCatalog,
};
#[cfg(feature = "sub_flow")]
use reifydb_core::commit::queue::{EphemeralSubscriptionQueuePosition, FlowQueuePosition};
use reifydb_core::{
	CoreVersion,
	commit::queue::CommitQueue,
	event::{EventBus, transaction::PostCommitEvent},
	metrics::registry::MetricsRegistry,
	util::ioc::IocContainer,
	wal::sync::WalMode,
};
#[cfg(not(reifydb_single_threaded))]
use reifydb_engine_impl::remote::RemoteRegistry;
use reifydb_engine_impl::{EngineVersion, engine::EngineInternals, new_engine, vm::services::EngineConfig};
#[cfg(feature = "wasm")]
use reifydb_extension::function::extern_wasm::loader::register_extern_wasm_scalar_functions_from_dir;
#[cfg(reifydb_target = "host")]
use reifydb_extension::procedure::extern_c::loader::register_procedures_from_dir;
#[cfg(feature = "wasm")]
use reifydb_extension::procedure::extern_wasm::loader::register_extern_wasm_procedures_from_dir;
use reifydb_model::{
	interface::{
		catalog::config::ConfigKey,
		version::{ComponentType, HasVersion, SystemVersion},
	},
	lifecycle::metrics::LifecycleMetrics,
};
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::{RqlCompilerVersion, compiler::Compiler};
use reifydb_rql_expression::{
	DESCRIPTION as RQL_EXPRESSION_DESCRIPTION, NAME as RQL_EXPRESSION_NAME, VERSION as RQL_EXPRESSION_VERSION,
};
use reifydb_rql_syntax::{
	DESCRIPTION as RQL_SYNTAX_DESCRIPTION, NAME as RQL_SYNTAX_NAME, VERSION as RQL_SYNTAX_VERSION,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_store_column_api::block_encoding::registry::BlockEncodings;
use reifydb_store_multi::MultiStoreVersion;
use reifydb_store_operator::OperatorStoreVersion;
use reifydb_store_single::SingleStoreVersion;
use reifydb_sub_api::subsystem::SubsystemFactory;
use reifydb_sub_lifecycle::factory::LifecycleSubsystemFactory;
use reifydb_sub_metrics::factory::MetricsSubsystemFactory;
#[cfg(feature = "column")]
use reifydb_sub_store::factory::StorageSubsystemFactory;
#[cfg(feature = "sub_flow")]
use reifydb_sub_subscription_durable::subsystem::DurableSubscriptionSubsystemFactory;
#[cfg(feature = "sub_flow")]
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystemFactory;
#[cfg(not(reifydb_single_threaded))]
use reifydb_sub_task::factory::{TaskConfig, TaskSubsystemFactory};
use reifydb_transaction_api::{
	multi::transaction::MultiTransaction, single::SingleTransaction, transaction::Transaction,
};
use reifydb_transaction_impl::{TransactionVersion, multi::transaction::api::MultiStorage, wal::CommitLogMetrics};
use reifydb_value::{byte_size::ByteSize, error::ValueError, value::identity::IdentityId};
use reifydb_wal::device::Roll;

#[cfg(not(reifydb_single_threaded))]
use crate::system::tasks::create_system_tasks;
use crate::{
	boot::Bootloader, builder::database::DatabaseBuilder, database::Database, health::HealthMonitor,
	subsystem::Subsystems,
};

impl DatabaseBuilder {
	pub fn build(mut self) -> Result<Database, ValueError> {
		#[cfg(reifydb_assertions)]
		self.ioc.resolve::<CatalogCache>()?
			.mark_pending_config_overrides(self.bootstrap_configs.iter().map(|(key, _)| *key));

		#[cfg(feature = "sub_tracing")]
		if let Some(ref factory) = self.tracing_factory {
			self.interceptors = factory.provide_interceptors(self.interceptors, &self.ioc);
		}

		#[cfg(feature = "sub_flow")]
		if let Some(ref factory) = self.flow_factory {
			self.interceptors = factory.provide_interceptors(self.interceptors, &self.ioc);
		}

		#[cfg(not(reifydb_single_threaded))]
		if let Some(ref factory) = self.task_factory {
			self.interceptors = factory.provide_interceptors(self.interceptors, &self.ioc);
		}

		for factory in &self.factories {
			self.interceptors = factory.provide_interceptors(self.interceptors, &self.ioc);
		}

		let catalog = self.ioc.resolve::<CatalogCache>()?;
		let multi = self.ioc.resolve::<MultiTransaction>()?;
		let single = self.ioc.resolve::<SingleTransaction>()?;
		let eventbus = self.ioc.resolve::<EventBus>()?;

		let runtime = self.runtime.take().expect("Runtime must be set via with_runtime()");
		let runtime_context = RuntimeContext::builder(runtime.task_spawner())
			.clock(runtime.clock().clone())
			.rng(runtime.rng().clone())
			.version_epoch(self.version_epoch.clone())
			.build();
		load_catalog_cache(&multi, &single, &catalog, &runtime_context)?;

		seed_bootstrap_configs(&multi, &catalog, &self.bootstrap_configs)?;

		multi.bootstrapping_completed();
		multi.wal()
			.sync()
			.unwrap_or_else(|err| panic!("bootstrap commits failed to flush the commit log: {err}"));

		let spawner = runtime.spawner();
		let clock = runtime.clock().clone();
		let rng = runtime.rng().clone();
		let runtime_handle = runtime.handle();
		multi.wal().spawn_write(&spawner);
		multi.wal().spawn_sync(&spawner);
		if multi.wal().spawn_roll(&spawner).is_some() {
			multi.wal().device().prepare().unwrap_or_else(|err| {
				panic!("the commit log failed to prepare its first spare file: {err}")
			});
		}
		#[cfg(not(reifydb_single_threaded))]
		let tokio_handle = runtime.tokio();

		self.ioc =
			self.ioc.register(spawner.clone())
				.register(clock.clone())
				.register(rng.clone())
				.register(runtime_handle.clone());
		#[cfg(not(reifydb_single_threaded))]
		{
			self.ioc = self.ioc.register(tokio_handle.clone());
		}

		let resumed_at = multi.current_version()?;

		let commit_queue = CommitQueue::new(
			ByteSize::from_bytes(multi.config().get_config_uint64(ConfigKey::CommitQueueBytes)),
			multi.wal().mode() != WalMode::Off,
			resumed_at,
			multi.config().get_config_uint64(ConfigKey::FlowLookupTrackerEntries) as usize,
			clock.clone(),
		);
		self.ioc = self.ioc.register(commit_queue.clone());
		#[cfg(feature = "sub_flow")]
		if self.flow_factory.is_some() {
			self.ioc = self.ioc.register(FlowQueuePosition(commit_queue.position("flow")));
		}
		#[cfg(feature = "sub_flow")]
		{
			self.ioc = self.ioc.register(EphemeralSubscriptionQueuePosition(
				commit_queue.position("ephemeral_subscription"),
			));
		}

		let multi_store = self.multi_store.clone().expect("MultiStore must be set via with_stores()");
		let single_store = self.single_store.clone().expect("SingleStore must be set via with_stores()");
		let operator_store = self.operator_store.clone().expect("OperatorStore must be set via with_stores()");

		self.ioc = self.ioc.register(single_store.clone());
		self.ioc = self.ioc.register(multi_store.clone());
		self.ioc = self.ioc.register(operator_store.clone());
		self.ioc = self.ioc.register(LifecycleMetrics::new());

		let metrics_registry = self.ioc.resolve::<MetricsRegistry>()?;
		metrics_registry.register_collectors(multi_store.metrics_collectors());
		metrics_registry.register_collectors(single_store.metrics_collectors());
		metrics_registry.register_collectors(operator_store.metrics_collectors());
		metrics_registry.register_collector(Arc::new(commit_queue.clone()));
		metrics_registry.register_collector(Arc::new(CommitLogMetrics::new(multi.wal().clone())));

		#[cfg(feature = "column")]
		let block_encodings = if let Some(configurator) = self.block_encodings_configurator {
			configurator(BlockEncodings::builder()).configure()
		} else {
			BlockEncodings::empty()
		};
		#[cfg(not(feature = "column"))]
		let block_encodings = BlockEncodings::empty();
		self.ioc = self.ioc.register(block_encodings.clone());

		let routines = {
			let mut routines_builder = Routines::builder();
			routines_builder = in_process_functions_default(routines_builder);
			routines_builder = in_process_procedures_default(routines_builder);

			#[cfg(reifydb_target = "host")]
			if let Some(dir) = &self.procedure_dir {
				routines_builder = register_procedures_from_dir(dir, routines_builder)?;
			}

			#[cfg(feature = "wasm")]
			if let Some(dir) = &self.wasm_procedure_dir {
				routines_builder = register_extern_wasm_procedures_from_dir(dir, routines_builder)?;
			}

			#[cfg(feature = "wasm")]
			if let Some(dir) = &self.wasm_function_dir {
				routines_builder =
					register_extern_wasm_scalar_functions_from_dir(dir, routines_builder)?;
			}

			if let Some(configurator) = self.routines_configurator {
				routines_builder = configurator(routines_builder);
			}

			if let Some(configurator) = self.handlers_configurator {
				routines_builder = configurator(routines_builder);
			}

			routines_builder.configure()
		};

		#[cfg(not(reifydb_single_threaded))]
		let remote_registry = RemoteRegistry::new(tokio_handle.clone());

		let auth_config = match self.auth_configurator.take() {
			Some(configurator) => configurator(AuthConfigurator::new()).configure(),
			None => AuthServiceConfig::default(),
		};

		let auth_registry = {
			let mut registry = AuthenticationRegistry::new(clock.clone(), rng.clone());
			if let Some(secret) = auth_config.github_client_secret.clone() {
				registry = registry.with_github_client_secret(secret);
			}
			for provider in self.auth_providers.drain(..) {
				registry.register(provider);
			}
			Arc::new(registry)
		};

		let hook_targets = self.interceptors.targets().to_vec();
		let engine = new_engine(
			multi.clone(),
			single.clone(),
			eventbus.clone(),
			self.interceptors.build()?,
			new_catalog(catalog.clone()),
			EngineConfig {
				compiler: Compiler::shared,
				runtime_context: runtime_context.clone(),
				routines,
				block_encodings,
				ioc: self.ioc.clone(),
				auth_registry: auth_registry.clone(),
				sleeper: runtime.sleeper(),
				#[cfg(not(reifydb_single_threaded))]
				remote_registry: Some(remote_registry),
			},
		);

		self.ioc = self.ioc.register(engine.clone());
		metrics_registry.register_collector(engine.services().compiler.clone());
		metrics_registry.register_collector(Arc::new(engine.services().policies.clone()));

		let mut clear_on_failure = ClearIocOnFailure::new(self.ioc.clone());

		let auth_service = AuthService::new(
			Arc::new(engine.clone()),
			auth_registry,
			rng.clone(),
			clock.clone(),
			auth_config,
		);
		self.ioc = self.ioc.register(auth_service.clone());

		eventbus.register::<PostCommitEvent, _>(commit_queue);

		match self.metric_objects {
			true => bootstrap_system_objects(&multi, &single, &catalog, &eventbus, &runtime_context)?,
			false => bootstrap_system_objects_without_metrics(
				&multi,
				&single,
				&catalog,
				&eventbus,
				&runtime_context,
			)?,
		}
		apply_bootstrap_configs(
			&multi,
			&single,
			&catalog,
			&eventbus,
			&self.bootstrap_configs,
			&runtime_context,
		)?;

		let mut hook_check = engine.begin_query(IdentityId::system())?;
		engine.catalog().check_hook_targets(&mut Transaction::Query(&mut hook_check), &hook_targets)?;
		drop(hook_check);
		catalog.set_hook_targets(hook_targets);

		let bootloader = Bootloader::new(engine.clone());
		bootloader.load()?;

		#[cfg(feature = "sub_flow")]
		let flow_running = self.flow_factory.is_some();
		#[cfg(not(feature = "sub_flow"))]
		let flow_running = false;
		if !flow_running && !self.flow_offline {
			bootloader.require_flow()?;
		}

		#[cfg(feature = "sub_flow")]
		if let Some(ref factory) = self.flow_factory {
			factory.publish_catalog(&self.ioc)?;
		}

		let mut all_versions = vec![
			SystemVersion {
				name: "reifydb".to_string(),
				version: env!("CARGO_PKG_VERSION").to_string(),
				description: "ReifyDB Database System".to_string(),
				r#type: ComponentType::Package,
			},
			CoreVersion.version(),
			EngineVersion.version(),
			CatalogVersion.version(),
			MultiStoreVersion.version(),
			SingleStoreVersion.version(),
			OperatorStoreVersion.version(),
			TransactionVersion.version(),
			AuthVersion.version(),
			RqlCompilerVersion.version(),
			SystemVersion::module(RQL_SYNTAX_NAME, RQL_SYNTAX_VERSION, RQL_SYNTAX_DESCRIPTION),
			SystemVersion::module(RQL_EXPRESSION_NAME, RQL_EXPRESSION_VERSION, RQL_EXPRESSION_DESCRIPTION),
		];

		// IMPORTANT: order matters for shutdown - subsystems are stopped in REVERSE order.
		// Metrics and tracing are added first so they are stopped last and can still record the
		// shutdown of every other subsystem.
		let health_monitor = Arc::new(HealthMonitor::new(clock.clone()));
		self.ioc = self.ioc.register(Arc::clone(&health_monitor));
		let mut subsystems = Subsystems::new(Arc::clone(&health_monitor));

		if !self.metrics_offline {
			let factory = Box::new(MetricsSubsystemFactory::new());
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		#[cfg(feature = "sub_tracing")]
		if let Some(factory) = self.tracing_factory {
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		#[cfg(feature = "sub_flow")]
		if let Some(factory) = self.flow_factory {
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		bootloader.apply_migrations(&self.migrations)?;

		#[cfg(feature = "sub_flow")]
		{
			let factory = Box::new(EphemeralSubscriptionSubsystemFactory);
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		#[cfg(feature = "sub_flow")]
		{
			let factory = Box::new(DurableSubscriptionSubsystemFactory);
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		#[cfg(not(reifydb_single_threaded))]
		{
			let factory = match self.task_factory {
				Some(factory) => factory,
				None => Box::new(TaskSubsystemFactory::with_config(TaskConfig::new(
					create_system_tasks(&self.ioc)?,
				))),
			};
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		#[cfg(feature = "column")]
		{
			let storage = match self.storage_config.take() {
				Some(config) => StorageSubsystemFactory::new(config),
				None => StorageSubsystemFactory::default(),
			};
			#[cfg(reifydb_target = "host")]
			let storage = storage.with_column_dir(self.column_dir.take());
			let storage = match self.column_store.take() {
				Some(store) => storage.with_column_store(store),
				None => storage,
			};
			let factory: Box<dyn SubsystemFactory> = Box::new(storage);
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		for factory in self.factories {
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		if self.lifecycle {
			let factory: Box<dyn SubsystemFactory> = Box::new(LifecycleSubsystemFactory);
			let subsystem = factory.create(&self.ioc)?;
			all_versions.push(subsystem.version());
			subsystems.add_subsystem(subsystem);
		}

		if let Some(git_hash) = option_env!("GIT_HASH") {
			all_versions.push(SystemVersion {
				name: "git-hash".to_string(),
				version: git_hash.to_string(),
				description: "Git commit hash at build time".to_string(),
				r#type: ComponentType::Build,
			});
		}

		let system_catalog = SystemCatalog::new(all_versions);
		self.ioc.register(system_catalog);

		clear_on_failure.disarm();

		Ok(Database::new(
			engine,
			auth_service,
			subsystems,
			health_monitor,
			spawner,
			clock,
			runtime_handle,
			runtime,
		)
		.fast_shutdown_on_drop(self.fast_shutdown))
	}
}

struct ClearIocOnFailure {
	ioc: IocContainer,
	armed: bool,
}

impl ClearIocOnFailure {
	fn new(ioc: IocContainer) -> Self {
		Self {
			ioc,
			armed: true,
		}
	}

	fn disarm(&mut self) {
		self.armed = false;
	}
}

impl Drop for ClearIocOnFailure {
	fn drop(&mut self) {
		if self.armed {
			self.ioc.clear();
		}
	}
}
