// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::PathBuf, sync::Arc};

use reifydb_core::{event::EventBus, wal::sync::WalMode};
use reifydb_model::{default::store::operator_page_size, interface::catalog::config::GetConfig};
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{clock::Clock, rng::Rng},
	io::fs::{Fs, host::HostFs},
	version_epoch::VersionEpoch,
};
use reifydb_sqlite::{DbPath, SqliteConfig, SynchronousMode};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::{
	MultiStore,
	config::{
		CommitStoreConfig as MultiCommitStoreConfig, MultiStoreConfig,
		PersistentConfig as MultiPersistentConfig,
	},
	tier::{persistent::MultiPersistentTier, point::MultiPointConfig, range::MultiRangeConfig},
};
use reifydb_store_operator::{
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring, MemoryOnlyConfig, OperatorPersistentConfig},
	flush::FlushProbe,
	persistent::PersistentTier,
	store::{buffered_disk_operator_store, memory_only_operator_store},
};
#[cfg(feature = "testing")]
use reifydb_store_operator::{hooks::OperatorHooks, persistent::testing::TestingPersistent};
use reifydb_store_single::{
	SingleStore,
	config::{
		CommitBufferConfig as SingleCommitBufferConfig, PersistentConfig as SinglePersistentConfig,
		SingleStoreConfig,
	},
	tier::commit::buffer::SingleCommitBufferTier,
};
use reifydb_transaction_api::{
	multi::transaction::MultiTransaction,
	single::SingleTransaction,
	wal::{CheckpointedStore, WalConfig},
};
use reifydb_transaction_impl::{
	multi::transaction::{api::MultiStorage, new_multi_transaction},
	single::new_single_transaction,
	wal::{CommitWalImpl, Recovery, floor_checkpoint, nop_wal, open_wal, replay_operator, replay_single},
};
use reifydb_value::value::duration::Duration;

use crate::builder::Engine;

pub mod embedded;
mod export;
pub mod migration;
pub mod server;

/// The catalog key is the single source for this pragma, so an inherited value must not reach open.
pub(crate) fn multi_sqlite_config(config: &SqliteConfig) -> SqliteConfig {
	let path = match &config.path {
		DbPath::File(p) => DbPath::File(p.with_extension("").join("multi.db")),
		DbPath::Memory(p) => DbPath::Memory(p.with_extension("").join("multi.db")),
		DbPath::Tmpfs(p) => DbPath::Tmpfs(p.with_extension("").join("multi.db")),
	};
	SqliteConfig {
		path,
		synchronous_mode: Some(SynchronousMode::Full),
		wal_autocheckpoint: None,
		..config.clone()
	}
}

pub(crate) fn single_sqlite_config(config: &SqliteConfig) -> SqliteConfig {
	let path = match &config.path {
		DbPath::File(p) => DbPath::File(p.with_extension("").join("single.db")),
		DbPath::Memory(p) => DbPath::Memory(p.with_extension("").join("single.db")),
		DbPath::Tmpfs(p) => DbPath::Tmpfs(p.with_extension("").join("single.db")),
	};
	SqliteConfig {
		path,
		synchronous_mode: Some(SynchronousMode::Full),
		wal_autocheckpoint: None,
		..config.clone()
	}
}

pub(crate) fn operator_sqlite_config(config: &SqliteConfig) -> SqliteConfig {
	let path = match &config.path {
		DbPath::File(p) => DbPath::File(p.with_extension("").join("operator.db")),
		DbPath::Memory(p) => DbPath::Memory(p.with_extension("").join("operator.db")),
		DbPath::Tmpfs(p) => DbPath::Tmpfs(p.with_extension("").join("operator.db")),
	};
	SqliteConfig {
		path,
		page_size: Some(operator_page_size()),
		synchronous_mode: Some(SynchronousMode::Full),
		wal_autocheckpoint: None,
		..config.clone()
	}
}

#[cfg(all(feature = "column", reifydb_target = "host"))]
pub(crate) fn column_dir(config: &SqliteConfig) -> PathBuf {
	match &config.path {
		DbPath::File(p) | DbPath::Memory(p) | DbPath::Tmpfs(p) => p.with_extension("").join("column"),
	}
}

pub(crate) fn wal_dir(config: &SqliteConfig) -> PathBuf {
	match &config.path {
		DbPath::File(p) | DbPath::Memory(p) | DbPath::Tmpfs(p) => p.with_extension("").join("wal"),
	}
}

pub(crate) fn wal_fs(config: &SqliteConfig) -> Fs {
	Fs::Host(match &config.path {
		DbPath::File(_) => HostFs::new(),
		DbPath::Memory(_) | DbPath::Tmpfs(_) => HostFs::without_reserve(),
	})
}

pub(crate) fn commit_wal<E: Engine>(
	engine: &E,
	clock: &Clock,
	wal_config: WalConfig,
	wal_fs: Option<(Fs, PathBuf)>,
) -> CommitWalImpl {
	let enabled = wal_config.mode != WalMode::Off;
	if let (true, Some((fs, dir))) = (enabled, wal_fs) {
		return open_wal(fs, clock.clone(), &dir, wal_config)
			.unwrap_or_else(|err| panic!("commit log at {} failed to open: {err}", dir.display()));
	}
	if !enabled {
		engine.refuse_leftover_wal();
		return nop_wal(wal_config.segment_bytes)
			.unwrap_or_else(|err| panic!("no-op commit log failed to open: {err}"));
	}
	engine.open_commit_wal(clock, wal_config)
}

pub(crate) fn create_memory_store_with(
	multi_commit_store: CommitStore,
	operator: MemoryOnlyConfig,
	wal: &CommitWalImpl,
	wal_enabled: bool,
	clock: &Clock,
	spawner: &ActorSpawner,
) -> (MultiStore, SingleStore, OperatorStore, SingleTransaction, EventBus) {
	let eventbus = EventBus::new(spawner);

	let multi_store = MultiStore::standard(MultiStoreConfig {
		commit: MultiCommitStoreConfig {
			storage: multi_commit_store,
		},
		persistent: None,
		point: None,
		range: None,
		spawner: spawner.clone(),
		clock: Clock::Real,
	});

	let single_store = SingleStore::standard(SingleStoreConfig {
		commit: Some(SingleCommitBufferConfig {
			storage: SingleCommitBufferTier::memory(),
		}),
		persistent: None,
		spawner: spawner.clone(),
		clock: Clock::Real,
	});

	let operator_store = memory_only_operator_store(operator);

	let saved_lsn = single_store
		.saved_lsn()
		.unwrap_or_else(|err| panic!("single.db saved lsn could not be read at boot: {err}"));
	replay_single(wal, &single_store, saved_lsn, wal_enabled);
	let operator_saved_lsn = operator_store
		.saved_lsn()
		.unwrap_or_else(|err| panic!("operator.db saved lsn could not be read at boot: {err}"));
	replay_operator(wal, &operator_store, operator_saved_lsn, wal_enabled);
	let transaction_single =
		new_single_transaction(single_store.clone(), eventbus.clone(), wal.clone(), clock.clone());
	(multi_store, single_store, operator_store, transaction_single, eventbus)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_sqlite_store_with(
	multi_commit_store: CommitStore,
	multi_persistent: MultiPersistentTier,
	multi_point: Option<MultiPointConfig>,
	multi_range: Option<MultiRangeConfig>,
	operator_wal_autocheckpoint: u32,
	operator_buffer: BufferLimits,
	operator_flush_interval: Duration,
	single_flush_interval: Duration,
	config: SqliteConfig,
	operator: BufferedDiskConfig,
	#[cfg(feature = "testing")] operator_hooks: Option<OperatorHooks>,
	wal: &CommitWalImpl,
	wal_enabled: bool,
	clock: &Clock,
	spawner: &ActorSpawner,
) -> (MultiStore, SingleStore, OperatorStore, SingleTransaction, EventBus) {
	let eventbus = EventBus::new(spawner);

	let multi_store = MultiStore::standard(MultiStoreConfig {
		commit: MultiCommitStoreConfig {
			storage: multi_commit_store,
		},
		persistent: Some(MultiPersistentConfig::opened(multi_persistent)),
		point: multi_point,
		range: multi_range,
		spawner: spawner.clone(),
		clock: Clock::Real,
	});

	let single_config = single_sqlite_config(&config);
	let single_store = SingleStore::standard(SingleStoreConfig {
		commit: Some(SingleCommitBufferConfig {
			storage: SingleCommitBufferTier::memory(),
		}),
		persistent: Some(SinglePersistentConfig::sqlite(
			single_config,
			floor_checkpoint(wal, CheckpointedStore::Single),
		)
		.flush_interval(single_flush_interval)),
		spawner: spawner.clone(),
		clock: Clock::Real,
	});

	let operator_persistent = PersistentTier::sqlite(operator_sqlite_config(&config));
	operator_persistent.set_checkpoint_threshold(operator_wal_autocheckpoint);
	#[cfg(feature = "testing")]
	let (operator_persistent, operator_probe) = match operator_hooks {
		Some(hooks) => (
			PersistentTier::Testing(TestingPersistent::over_tier(operator_persistent, hooks.persistent)),
			FlushProbe::Testing(hooks.flush),
		),
		None => (operator_persistent, FlushProbe::Off),
	};
	#[cfg(not(feature = "testing"))]
	let operator_probe = FlushProbe::Off;
	let operator_store = buffered_disk_operator_store(
		BufferedDiskConfig {
			buffer: operator_buffer,
			flush_interval: operator_flush_interval,
			..operator
		},
		BufferedDiskWiring {
			persistent: OperatorPersistentConfig::opened_with_checkpoint(
				operator_persistent,
				floor_checkpoint(wal, CheckpointedStore::Operator),
			),
			spawner: spawner.clone(),
			hooks: operator_probe,
		},
	);

	let saved_lsn = single_store
		.saved_lsn()
		.unwrap_or_else(|err| panic!("single.db saved lsn could not be read at boot: {err}"));
	replay_single(wal, &single_store, saved_lsn, wal_enabled);
	let operator_saved_lsn = operator_store
		.saved_lsn()
		.unwrap_or_else(|err| panic!("operator.db saved lsn could not be read at boot: {err}"));
	replay_operator(wal, &operator_store, operator_saved_lsn, wal_enabled);
	let transaction_single =
		new_single_transaction(single_store.clone(), eventbus.clone(), wal.clone(), clock.clone());
	(multi_store, single_store, operator_store, transaction_single, eventbus)
}

pub(crate) fn transaction(
	input: (MultiStore, SingleStore, SingleTransaction, EventBus),
	spawner: ActorSpawner,
	clock: Clock,
	version_epoch: VersionEpoch,
	rng: Rng,
	config: Arc<dyn GetConfig>,
	wal: CommitWalImpl,
	recovery: Recovery,
) -> (MultiTransaction, SingleTransaction, EventBus) {
	let multi = new_multi_transaction(
		input.0,
		input.3.clone(),
		spawner,
		clock,
		version_epoch,
		rng,
		config,
		wal,
		recovery,
	)
	.unwrap();
	let checkpoint = multi.store_checkpoint(CheckpointedStore::Multi).unwrap();
	multi.store().set_wal_checkpoint(checkpoint);
	(multi, input.2, input.3)
}

#[cfg(test)]
mod tests;
