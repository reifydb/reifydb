// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(feature = "column", reifydb_target = "host"))]
use std::path::PathBuf;

use reifydb_core::event::EventBus;
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::clock::Clock,
	io::fs::{Fs, ReadDir, host::HostFs},
};
use reifydb_sqlite::SqliteConfig;
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::{
	MultiStore,
	tier::{persistent::MultiPersistentTier, point::MultiPointConfig, range::MultiRangeConfig},
};
use reifydb_store_operator::config::{BufferLimits, BufferedDiskConfig, MemoryOnlyConfig};
#[cfg(feature = "testing")]
use reifydb_store_operator::hooks::OperatorHooks;
use reifydb_store_single::SingleStore;
use reifydb_transaction_api::{single::SingleTransaction, wal::WalConfig};
use reifydb_transaction_impl::wal::{CommitWalImpl, memory_wal_with_mode, open_wal};
use reifydb_value::value::duration::Duration;

#[cfg(all(feature = "column", reifydb_target = "host"))]
use crate::api::column_dir;
use crate::api::{create_memory_store_with, create_sqlite_store_with, multi_sqlite_config, wal_dir, wal_fs};

mod sealed {
	#[cfg(all(feature = "column", reifydb_target = "host"))]
	use super::PathBuf;
	use super::{
		ActorSpawner, BufferLimits, Clock, CommitStore, CommitWalImpl, Duration, EventBus, MultiPersistentTier,
		MultiPointConfig, MultiRangeConfig, MultiStore, OperatorStore, SingleStore, SingleTransaction,
		WalConfig,
	};

	pub trait Sealed {
		fn open_multi_persistent(&self) -> Option<MultiPersistentTier>;

		#[allow(clippy::too_many_arguments)]
		fn create_stores(
			&self,
			multi_commit_store: CommitStore,
			multi_persistent: Option<MultiPersistentTier>,
			multi_point: Option<MultiPointConfig>,
			multi_range: Option<MultiRangeConfig>,
			operator_wal_autocheckpoint: u32,
			operator_buffer: BufferLimits,
			operator_flush_interval: Duration,
			single_flush_interval: Duration,
			wal: &CommitWalImpl,
			wal_enabled: bool,
			clock: &Clock,
			spawner: &ActorSpawner,
		) -> (MultiStore, SingleStore, OperatorStore, SingleTransaction, EventBus);

		fn refuse_leftover_wal(&self);

		fn open_commit_wal(&self, clock: &Clock, wal_config: WalConfig) -> CommitWalImpl;

		#[cfg(all(feature = "column", reifydb_target = "host"))]
		fn column_dir(&self) -> Option<PathBuf>;
	}
}

pub struct Sqlite {
	pub(crate) config: SqliteConfig,
	pub(crate) operator: BufferedDiskConfig,
	#[cfg(feature = "testing")]
	pub(crate) operator_hooks: Option<OperatorHooks>,
}

pub struct Memory(pub(crate) MemoryOnlyConfig);

impl Memory {
	pub fn new() -> Self {
		Self(MemoryOnlyConfig::default())
	}
}

impl Sqlite {
	pub fn new(config: SqliteConfig) -> Self {
		Self {
			config,
			operator: BufferedDiskConfig::default(),
			#[cfg(feature = "testing")]
			operator_hooks: None,
		}
	}

	pub fn with_operator_store_config(mut self, config: BufferedDiskConfig) -> Self {
		self.operator = config;
		self
	}

	#[cfg(feature = "testing")]
	pub fn with_operator_hooks(mut self, hooks: OperatorHooks) -> Self {
		self.operator_hooks = Some(hooks);
		self
	}
}

pub trait Engine: sealed::Sealed {}

impl Engine for Sqlite {}

impl Engine for Memory {}

impl sealed::Sealed for Sqlite {
	fn open_multi_persistent(&self) -> Option<MultiPersistentTier> {
		Some(MultiPersistentTier::sqlite(multi_sqlite_config(&self.config)))
	}

	fn create_stores(
		&self,
		multi_commit_store: CommitStore,
		multi_persistent: Option<MultiPersistentTier>,
		multi_point: Option<MultiPointConfig>,
		multi_range: Option<MultiRangeConfig>,
		operator_wal_autocheckpoint: u32,
		operator_buffer: BufferLimits,
		operator_flush_interval: Duration,
		single_flush_interval: Duration,
		wal: &CommitWalImpl,
		wal_enabled: bool,
		clock: &Clock,
		spawner: &ActorSpawner,
	) -> (MultiStore, SingleStore, OperatorStore, SingleTransaction, EventBus) {
		create_sqlite_store_with(
			multi_commit_store,
			multi_persistent.expect("sqlite storage must supply an opened persistent tier"),
			multi_point,
			multi_range,
			operator_wal_autocheckpoint,
			operator_buffer,
			operator_flush_interval,
			single_flush_interval,
			self.config.clone(),
			self.operator,
			#[cfg(feature = "testing")]
			self.operator_hooks.clone(),
			wal,
			wal_enabled,
			clock,
			spawner,
		)
	}

	fn refuse_leftover_wal(&self) {
		let dir = wal_dir(&self.config);
		let parent = dir.parent().unwrap_or_else(|| panic!("commit log at {} has no parent", dir.display()));
		let entries = Fs::Host(HostFs::new())
			.read_dir(parent)
			.unwrap_or_else(|err| panic!("{} could not be listed at boot: {err}", parent.display()));
		if entries.iter().any(|entry| entry == &dir) {
			panic!(
				"commit log at {} exists but the wal is disabled: delete it, or boot once with the wal \
				 enabled to replay it",
				dir.display()
			);
		}
	}

	fn open_commit_wal(&self, clock: &Clock, wal_config: WalConfig) -> CommitWalImpl {
		let dir = wal_dir(&self.config);
		open_wal(wal_fs(&self.config), clock.clone(), &dir, wal_config)
			.unwrap_or_else(|err| panic!("commit log at {} failed to open: {err}", dir.display()))
	}

	#[cfg(all(feature = "column", reifydb_target = "host"))]
	fn column_dir(&self) -> Option<PathBuf> {
		Some(column_dir(&self.config))
	}
}

impl sealed::Sealed for Memory {
	fn open_multi_persistent(&self) -> Option<MultiPersistentTier> {
		None
	}

	fn create_stores(
		&self,
		multi_commit_store: CommitStore,
		_multi_persistent: Option<MultiPersistentTier>,
		_multi_point: Option<MultiPointConfig>,
		_multi_range: Option<MultiRangeConfig>,
		_operator_wal_autocheckpoint: u32,
		_operator_buffer: BufferLimits,
		_operator_flush_interval: Duration,
		_single_flush_interval: Duration,
		wal: &CommitWalImpl,
		wal_enabled: bool,
		clock: &Clock,
		spawner: &ActorSpawner,
	) -> (MultiStore, SingleStore, OperatorStore, SingleTransaction, EventBus) {
		create_memory_store_with(multi_commit_store, self.0, wal, wal_enabled, clock, spawner)
	}

	fn refuse_leftover_wal(&self) {}

	fn open_commit_wal(&self, clock: &Clock, wal_config: WalConfig) -> CommitWalImpl {
		memory_wal_with_mode(clock.clone(), wal_config)
			.unwrap_or_else(|err| panic!("in-memory commit log failed to open: {err}"))
	}

	#[cfg(all(feature = "column", reifydb_target = "host"))]
	fn column_dir(&self) -> Option<PathBuf> {
		None
	}
}
