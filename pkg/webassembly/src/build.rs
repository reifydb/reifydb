// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

use std::sync::Arc;

#[cfg(feature = "console_error_panic_hook")]
use console_error_panic_hook::set_once as set_panic_hook;
use reifydb_auth::{
	AuthVersion,
	registry::AuthenticationRegistry,
	service::{AuthService, AuthServiceConfig},
};
use reifydb_catalog_impl::{
	CatalogVersion,
	bootstrap::{bootstrap_system_objects, load_catalog_cache},
	cache::CatalogCache,
	new_catalog,
	system::SystemCatalog,
};
use reifydb_core::{
	CoreVersion,
	commit::queue::{CommitQueue, FlowQueuePosition},
	event::{EventBus, transaction::PostCommitEvent},
	lifecycle::{coverage::LifecycleCoverage, registry::LifecycleRegistry},
	metrics::registry::MetricsRegistry,
	util::ioc::IocContainer,
};
use reifydb_engine::{EngineVersion, engine::StandardEngine, vm::services::EngineConfig};
use reifydb_extension::block_encoding::registry::BlockEncodings;
use reifydb_model::{
	common::CommitVersion,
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
use reifydb_runtime::{
	Runtime,
	config::RuntimeConfig,
	context::{RuntimeContext, spawner::Spawner},
	pool::PoolConfig,
	version_epoch::VersionEpoch,
};
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::{
	MultiStore, MultiStoreVersion,
	config::{CommitStoreConfig, MultiStoreConfig},
};
use reifydb_store_operator::{OperatorStoreVersion, config::MemoryOnlyConfig, store::memory_only_operator_store};
use reifydb_store_single::{SingleStore, SingleStoreVersion};
use reifydb_sub_api::subsystem::{Subsystem, SubsystemFactory};
use reifydb_sub_flow::{builder::FlowConfig, subsystem::FlowSubsystem};
use reifydb_sub_lifecycle::factory::LifecycleSubsystemFactory;
use reifydb_transaction_api::{interceptor::factory::InterceptorFactory, wal::CheckpointedStore};
use reifydb_transaction_impl::{
	TransactionVersion,
	multi::transaction::new_multi_transaction,
	single::new_single_transaction,
	wal::{memory_wal, replay},
};
use reifydb_value::byte_size::ByteSize;
use wasm_bindgen::prelude::*;

use crate::{WasmDB, console_log, error::JsError, session::WasmSession};

pub enum Wasm {}

pub type WasmRuntimeConfig = RuntimeConfig<Wasm>;

impl WasmDB {
	pub(crate) fn build(config: WasmRuntimeConfig) -> Result<WasmDB, JsValue> {
		#[cfg(feature = "console_error_panic_hook")]
		set_panic_hook();

		let runtime = Runtime::from_config(
			config,
			PoolConfig {
				signal_threads: 1,
				storage_threads: 1,
				relief_threads: 1,
				flow_threads: 1,
				subscription_threads: 1,
				maintenance_threads: 1,
				task_threads: 1,
				compute_threads: 1,
				async_threads: 1,
			},
		);

		let spawner = runtime.spawner();
		let clock = runtime.clock().clone();
		let rng = runtime.rng().clone();

		let eventbus = EventBus::new(&spawner);
		let multi_store = MultiStore::standard(MultiStoreConfig {
			commit: CommitStoreConfig {
				storage: CommitStore::new(),
			},
			persistent: None,
			point: None,
			range: None,
			spawner: spawner.clone(),
			clock: clock.clone(),
		});
		let single_store = SingleStore::testing_memory();
		let operator_store = memory_only_operator_store(MemoryOnlyConfig {});

		let wal = memory_wal(clock.clone()).map_err(|e| JsError::from_error(&e))?;
		let single = new_single_transaction(single_store.clone(), eventbus.clone(), wal.clone(), clock.clone());
		let catalog_cache = CatalogCache::new();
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
		.map_err(|e| JsError::from_error(&e))?;
		multi_store.set_wal_checkpoint(
			multi.store_checkpoint(CheckpointedStore::Multi).map_err(|e| JsError::from_error(&e))?,
		);

		let mut ioc = IocContainer::new();

		ioc = ioc.register(catalog_cache.clone());

		ioc = ioc.register(spawner.clone()).register(clock.clone()).register(rng.clone());

		ioc = ioc.register(MetricsRegistry::new());

		ioc = ioc.register(multi_store.clone());

		ioc = ioc.register(single_store.clone());

		ioc = ioc.register(operator_store.clone());

		ioc = ioc.register(LifecycleMetrics::new());

		ioc = ioc.register(LifecycleRegistry::new()).register(LifecycleCoverage::new());

		let ioc_ref = ioc.clone();

		let runtime_context = RuntimeContext::builder(Spawner::inline())
			.clock(clock.clone())
			.rng(rng.clone())
			.version_epoch(version_epoch.clone())
			.build();
		load_catalog_cache(&multi, &single, &catalog_cache, &runtime_context)
			.map_err(|e| JsError::from_error(&e))?;
		bootstrap_system_objects(&multi, &single, &catalog_cache, &eventbus, &runtime_context)
			.map_err(|e| JsError::from_error(&e))?;

		let commit_queue = CommitQueue::new(
			ByteSize::from_bytes(multi.config().get_config_uint64(ConfigKey::CommitQueueBytes)),
			true,
			multi.current_version().map_err(|e| JsError::from_error(&e))?,
			multi.config().get_config_uint64(ConfigKey::FlowLookupTrackerEntries) as usize,
			clock.clone(),
		);
		ioc = ioc.register(FlowQueuePosition(commit_queue.position("flow")));
		ioc = ioc.register(commit_queue.clone());

		let routines = {
			let b = Routines::builder();
			let b = in_process_functions_default(b);
			in_process_procedures_default(b).configure()
		};

		let auth_registry = Arc::new(AuthenticationRegistry::new(clock.clone(), rng.clone()));

		let eventbus_clone = eventbus.clone();
		let inner = StandardEngine::new(
			multi,
			single.clone(),
			eventbus,
			InterceptorFactory::default(),
			new_catalog(catalog_cache),
			EngineConfig {
				compiler: Compiler::shared,
				runtime_context,
				routines,
				block_encodings: BlockEncodings::empty(),
				ioc,
				auth_registry: auth_registry.clone(),
				sleeper: runtime.sleeper(),
				#[cfg(not(reifydb_single_threaded))]
				remote_registry: None,
			},
		);

		eventbus_clone.register::<PostCommitEvent, _>(commit_queue);

		let flow_config = FlowConfig {
			operators_dir: None,
			custom_operators: Default::default(),
		};
		console_log("[WASM] Creating FlowSubsystem...");
		FlowSubsystem::publish_operator_catalog(&flow_config, &inner);
		let flow_subsystem = FlowSubsystem::new(flow_config, inner.clone(), &ioc_ref)
			.map_err(|e| JsError::from_error(&e))?;
		console_log("[WASM] FlowSubsystem started successfully!");

		ioc_ref.register_service(inner.clone());
		let lifecycle_subsystem: Box<dyn Subsystem> =
			Box::new(LifecycleSubsystemFactory).create(&ioc_ref).map_err(|e| JsError::from_error(&e))?;

		let all_versions = vec![
			SystemVersion {
				name: "reifydb-webassembly".to_string(),
				version: env!("CARGO_PKG_VERSION").to_string(),
				description: "ReifyDB WebAssembly Engine".to_string(),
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
			flow_subsystem.version(),
			lifecycle_subsystem.version(),
		];

		ioc_ref.register_service(SystemCatalog::new(all_versions));

		let auth_service = AuthService::new(
			Arc::new(inner.clone()),
			auth_registry,
			rng.clone(),
			clock.clone(),
			AuthServiceConfig::default(),
		);

		Ok(WasmDB {
			inner,
			flow_subsystem,
			lifecycle_subsystem,
			auth_service,
			session: WasmSession::new(),
			_runtime: runtime,
		})
	}
}
