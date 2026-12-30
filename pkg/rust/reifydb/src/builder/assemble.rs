// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, path::PathBuf, sync::Arc};

use reifydb_catalog_impl::cache::CatalogCache;
use reifydb_core::wal::sync::WalMode;
use reifydb_model::{common::CommitVersion, interface::catalog::config::ConfigKey};
#[cfg(not(target_arch = "wasm32"))]
use reifydb_runtime::tls::install as install_tls;
use reifydb_runtime::{
	Runtime,
	config::RuntimeConfig,
	context::{RuntimeContext, clock::Clock, rng::Rng, spawner::Spawner, transaction::TransactionContext},
	fatal::install as install_fatal,
	io::fs::Fs,
	pool::PoolConfig,
	version_epoch::VersionEpoch,
};
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::tier::{persistent::MultiPersistentTier, point::MultiPointConfig, range::MultiRangeConfig};
use reifydb_store_operator::config::BufferLimits;
use reifydb_transaction_api::{
	interceptor::builder::InterceptorBuilder,
	wal::{WalConfig, WalConfigurator},
};
use reifydb_transaction_impl::wal::{CommitWalImpl, Recovery, replay};
use reifydb_value::{
	error::ValueError,
	value::{Value, duration::Duration},
};

use super::{DatabaseBuilder, Engine, options::DatabaseOptions, startup::resolve_startup_configs};
use crate::{
	Database,
	api::{commit_wal, transaction},
};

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
	wal_fs: Option<(Fs, PathBuf)>,
	clock: &Clock,
) -> Result<PoolConfigSources, ValueError> {
	let multi_commit_store = CommitStore::new();
	let multi_persistent = engine.open_multi_persistent();
	let (saved_through, persisted_high) = match multi_persistent.as_ref() {
		Some(persistent) => (persistent.saved_through()?, persistent.persisted_high_water()?),
		None => (CommitVersion(0), CommitVersion(0)),
	};
	let wal = commit_wal(engine, clock, wal_config, wal_fs);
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

pub fn database_builder<E: Engine, K>(
	engine: E,
	runtime: Option<RuntimeConfig<K>>,
	options: &mut DatabaseOptions,
) -> Result<DatabaseBuilder, ValueError> {
	let boot_clock = runtime.as_ref().map_or(Clock::Real, |config| config.clock.clone());
	let boot_ctx = TransactionContext::system(
		RuntimeContext::builder(Spawner::inline())
			.clock(boot_clock.clone())
			.rng(runtime.as_ref().map_or(Rng::Os, |config| config.rng.fork(b"startup")))
			.version_epoch(VersionEpoch::new())
			.build(),
	);
	let wal_config = options
		.wal_configurator
		.take()
		.map_or_else(WalConfigurator::new, |configurator| configurator(WalConfigurator::new()))
		.configure();
	#[cfg(feature = "testing")]
	let wal_fs = options.wal_fs.take();
	#[cfg(not(feature = "testing"))]
	let wal_fs = None;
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
	) = pool_config_from_sources(&boot_ctx, &engine, &options.bootstrap_configs, wal_config, wal_fs, &boot_clock)?;
	#[cfg(all(feature = "column", reifydb_target = "host"))]
	let column_dir = engine.column_dir();
	let runtime_config = runtime.unwrap_or_default();
	install_fatal(runtime_config.fatal);
	#[cfg(not(target_arch = "wasm32"))]
	install_tls(runtime_config.tls.clone());
	let runtime = Runtime::from_config(runtime_config, pool_config);

	let spawner = runtime.spawner();
	let clock = runtime.clock().clone();
	let rng = runtime.rng().clone();

	let (multi_store, single_store, operator_store, transaction_single, eventbus) = engine.create_stores(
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
		spawner,
		clock,
		version_epoch.clone(),
		rng,
		Arc::new(catalog_cache.clone()),
		wal,
		recovery,
	);

	let interceptors = mem::replace(&mut options.interceptors, InterceptorBuilder::new());
	let builder = DatabaseBuilder::new(catalog_cache, multi, single, eventbus, version_epoch)
		.with_interceptor_builder(interceptors)
		.with_runtime(runtime)
		.with_stores(multi_store, single_store, operator_store);

	#[cfg(all(feature = "column", reifydb_target = "host"))]
	let builder = builder.with_column_dir(column_dir);

	Ok(builder)
}

pub fn build_database<E: Engine, K>(
	engine: E,
	runtime: Option<RuntimeConfig<K>>,
	mut options: DatabaseOptions,
) -> Result<Database, ValueError> {
	let builder = database_builder(engine, runtime, &mut options)?;
	options.apply(builder)?.build()
}
