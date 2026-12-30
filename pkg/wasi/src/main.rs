// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::{
	error::Error,
	fmt::Write as FmtWrite,
	io,
	io::{BufRead, Write},
	sync::Arc,
	thread,
};

use reifydb_auth::{AuthVersion, registry::AuthenticationRegistry};
use reifydb_catalog_impl::{
	CatalogVersion,
	bootstrap::{apply_bootstrap_configs, bootstrap_system_objects, load_catalog_cache, seed_bootstrap_configs},
	cache::CatalogCache,
	new_catalog,
	system::SystemCatalog,
};
use reifydb_codec::result_set::{encode::encode_result_sets, options::EncodeOptions};
use reifydb_core::{
	CoreVersion,
	commit::queue::{CommitQueue, FlowQueuePosition},
	event::{EventBus, transaction::PostCommitEvent},
	metrics::registry::MetricsRegistry,
	util::ioc::IocContainer,
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_engine_impl::{EngineVersion, new_engine, vm::services::EngineConfig};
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
	actor::timers::drain_due_timers,
	config::RuntimeConfig,
	context::{
		RuntimeContext,
		clock::{Clock, MockClock},
		spawner::Spawner,
	},
	pool::PoolConfig,
	shutdown::{Shutdown, ShutdownErrors},
	version_epoch::VersionEpoch,
};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_store_column_api::block_encoding::registry::BlockEncodings;
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::{
	MultiStore, MultiStoreVersion,
	config::{CommitStoreConfig, MultiStoreConfig},
};
use reifydb_store_operator::{OperatorStoreVersion, config::MemoryOnlyConfig, store::memory_only_operator_store};
use reifydb_store_single::{SingleStore, SingleStoreVersion};
use reifydb_sub_flow::{builder::FlowConfig, subsystem::FlowSubsystem};
use reifydb_transaction_api::interceptor::factory::InterceptorFactory;
use reifydb_transaction_impl::{
	TransactionVersion,
	multi::transaction::new_multi_transaction,
	single::new_single_transaction,
	wal::{memory_wal, replay},
};
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId, value_type::ValueType},
};
use serde_json::{Value as JsonValue, from_str as json_from_str, json, to_writer as json_to_writer};

struct Bridge {
	engine: StandardEngine,
	flow_subsystem: FlowSubsystem,
	runtime: Runtime,
	mock_clock: Option<MockClock>,
}

enum Wasi {}

type WasiRuntimeConfig = RuntimeConfig<Wasi>;

impl Bridge {
	fn new(configs: &[(ConfigKey, Value)], mock_clock: bool) -> Result<Self, Box<dyn Error>> {
		let mock_clock = mock_clock.then(|| MockClock::from_millis(0));
		let mut runtime_config = WasiRuntimeConfig::default().seeded(0);
		if let Some(mock) = &mock_clock {
			runtime_config.clock = Clock::Mock(mock.clone());
		}
		let runtime = Runtime::from_config(
			runtime_config,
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
		let wal = memory_wal(clock.clone())?;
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
		)?;

		let mut ioc = IocContainer::new();
		ioc = ioc.register(catalog_cache.clone());
		ioc = ioc.register(spawner.clone()).register(clock.clone()).register(rng.clone());
		ioc = ioc.register(MetricsRegistry::new());
		ioc = ioc.register(multi_store.clone());
		ioc = ioc.register(single_store.clone());
		ioc = ioc.register(operator_store.clone());

		ioc = ioc.register(LifecycleMetrics::new());

		let ioc_ref = ioc.clone();

		let runtime_context = RuntimeContext::builder(Spawner::inline())
			.clock(clock.clone())
			.rng(rng.clone())
			.version_epoch(version_epoch.clone())
			.build();
		load_catalog_cache(&multi, &single, &catalog_cache, &runtime_context)?;
		seed_bootstrap_configs(&multi, &catalog_cache, configs)?;
		bootstrap_system_objects(&multi, &single, &catalog_cache, &eventbus, &runtime_context)?;
		apply_bootstrap_configs(&multi, &single, &catalog_cache, &eventbus, configs, &runtime_context)?;

		let commit_queue = CommitQueue::new(
			ByteSize::from_bytes(multi.config().get_config_uint64(ConfigKey::CommitQueueBytes)),
			true,
			multi.current_version()?,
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

		let eventbus_clone = eventbus.clone();
		let engine = new_engine(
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
				auth_registry: Arc::new(AuthenticationRegistry::new(clock.clone(), rng.clone())),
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
		eprintln!("[WASI] Creating FlowSubsystem...");
		FlowSubsystem::publish_operator_catalog(&flow_config, &engine);
		let flow_subsystem = FlowSubsystem::new(flow_config, engine.clone(), &ioc_ref)?;
		eprintln!("[WASI] FlowSubsystem started successfully!");

		let all_versions = vec![
			SystemVersion {
				name: "reifydb-wasi-bridge".to_string(),
				version: env!("CARGO_PKG_VERSION").to_string(),
				description: "ReifyDB WASI Bridge".to_string(),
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
		];

		ioc_ref.register_service(SystemCatalog::new(all_versions));

		Ok(Bridge {
			engine,
			flow_subsystem,
			runtime,
			mock_clock,
		})
	}
}

impl Bridge {
	fn shutdown(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("bridge");
		errors.step("flow", self.flow_subsystem.shutdown());
		errors.step("runtime", self.runtime.shutdown());
		let ioc = self.engine.ioc();
		if let Some(multi_store) = ioc.try_resolve::<MultiStore>() {
			errors.step("multi store", multi_store.shutdown());
		}
		if let Some(single_store) = ioc.try_resolve::<SingleStore>() {
			errors.step("single store", single_store.shutdown());
		}
		if let Some(operator_store) = ioc.try_resolve::<OperatorStore>() {
			errors.step("operator store", operator_store.shutdown());
		}
		errors.step("engine", self.engine.shutdown());
		errors.finish()
	}
}

impl Drop for Bridge {
	fn drop(&mut self) {
		if let Err(err) = self.shutdown() {
			if thread::panicking() {
				eprintln!("bridge shutdown failed during unwind: {err}");
			} else {
				panic!("bridge shutdown failed: {err}");
			}
		}
	}
}

fn parse_configs(msg: &JsonValue) -> Result<Vec<(ConfigKey, Value)>, Box<dyn Error>> {
	let Some(entries) = msg.get("configs") else {
		return Ok(Vec::new());
	};
	let entries = entries.as_object().ok_or("configs must be an object of key to number")?;
	let mut configs = Vec::with_capacity(entries.len());
	for (name, raw) in entries {
		let key: ConfigKey = name.parse()?;
		let n = raw.as_u64().ok_or_else(|| format!("config {name} must be an unsigned number"))?;
		let value = match key.expected_types().first() {
			Some(ValueType::Uint16) => Value::Uint16(u16::try_from(n)?),
			Some(ValueType::Uint64) => Value::Uint64(n),
			other => return Err(format!("config {name} has unsupported type {other:?}").into()),
		};
		configs.push((key, value));
	}
	Ok(configs)
}

fn hex(bytes: &[u8]) -> String {
	let mut out = String::with_capacity(bytes.len() * 2);
	for byte in bytes {
		let _ = write!(out, "{byte:02x}");
	}
	out
}

fn respond(obj: &JsonValue) {
	let mut stdout = io::stdout().lock();
	let _ = json_to_writer(&mut stdout, obj);
	let _ = stdout.write_all(b"\n");
	let _ = stdout.flush();
}

fn main() {
	let stdin = io::stdin();
	let reader = stdin.lock();
	let mut bridge: Option<Bridge> = None;

	for line in reader.lines() {
		let line = match line {
			Ok(l) => l,
			Err(_) => break,
		};
		if line.trim().is_empty() {
			continue;
		}

		let msg: JsonValue = match json_from_str(&line) {
			Ok(v) => v,
			Err(e) => {
				respond(&json!({"err": format!("invalid JSON: {}", e)}));
				continue;
			}
		};

		drain_due_timers();

		let cmd = msg.get("cmd").and_then(|v| v.as_str()).unwrap_or("");

		match cmd {
			"new" => match parse_configs(&msg).and_then(|configs| {
				Bridge::new(&configs, msg.get("mock_clock").and_then(|v| v.as_bool()).unwrap_or(false))
			}) {
				Ok(b) => {
					bridge = Some(b);
					respond(&json!({"ok": "ready"}));
				}
				Err(e) => {
					respond(&json!({"err": format!("{}", e)}));
				}
			},
			"command" => {
				let Some(b) = bridge.as_ref() else {
					respond(&json!({"err": "no database instance"}));
					continue;
				};
				let rql = msg.get("rql").and_then(|v| v.as_str()).unwrap_or("");
				match b.engine.command_as(IdentityId::root(), rql, Params::None).check() {
					Ok(result) => {
						match encode_result_sets(&result.result_sets, &EncodeOptions::fast()) {
							Ok(bytes) => respond(&json!({"ok": hex(&bytes)})),
							Err(e) => respond(&json!({"err": e.to_string()})),
						}
					}
					Err(e) => {
						respond(&json!({"err": format!("{}", e)}));
					}
				}
			}
			"admin" => {
				let Some(b) = bridge.as_ref() else {
					respond(&json!({"err": "no database instance"}));
					continue;
				};
				let rql = msg.get("rql").and_then(|v| v.as_str()).unwrap_or("");
				match b.engine.admin_as(IdentityId::root(), rql, Params::None).check() {
					Ok(result) => {
						match encode_result_sets(&result.result_sets, &EncodeOptions::fast()) {
							Ok(bytes) => respond(&json!({"ok": hex(&bytes)})),
							Err(e) => respond(&json!({"err": e.to_string()})),
						}
					}
					Err(e) => {
						respond(&json!({"err": format!("{}", e)}));
					}
				}
			}
			"query" => {
				let Some(b) = bridge.as_ref() else {
					respond(&json!({"err": "no database instance"}));
					continue;
				};
				let rql = msg.get("rql").and_then(|v| v.as_str()).unwrap_or("");
				match b.engine.query_as(IdentityId::root(), rql, Params::None).check() {
					Ok(result) => {
						match encode_result_sets(&result.result_sets, &EncodeOptions::fast()) {
							Ok(bytes) => respond(&json!({"ok": hex(&bytes)})),
							Err(e) => respond(&json!({"err": e.to_string()})),
						}
					}
					Err(e) => {
						respond(&json!({"err": format!("{}", e)}));
					}
				}
			}
			"advance_clock" => {
				let Some(b) = bridge.as_ref() else {
					respond(&json!({"err": "no database instance"}));
					continue;
				};
				let Some(mock) = b.mock_clock.as_ref() else {
					respond(
						&json!({"err": "advance_clock needs a bridge started with mock_clock"}),
					);
					continue;
				};
				let Some(millis) = msg.get("millis").and_then(|v| v.as_u64()) else {
					respond(&json!({"err": "advance_clock needs an unsigned millis"}));
					continue;
				};
				mock.advance_millis(millis);
				respond(&json!({"ok": "ok"}));
			}
			"query_count" => {
				let Some(b) = bridge.as_ref() else {
					respond(&json!({"err": "no database instance"}));
					continue;
				};
				let rql = msg.get("rql").and_then(|v| v.as_str()).unwrap_or("");
				match b.engine.query_as(IdentityId::root(), rql, Params::None).check() {
					Ok(result) => {
						let count: usize = result.iter().map(|f| f.row_count()).sum();
						respond(&json!({"ok": count.to_string()}));
					}
					Err(e) => {
						respond(&json!({"err": format!("{}", e)}));
					}
				}
			}
			"free" => {
				bridge.take();
				respond(&json!({"ok": "freed"}));
			}
			other => {
				respond(&json!({"err": format!("unknown command: {}", other)}));
			}
		}
	}
}
