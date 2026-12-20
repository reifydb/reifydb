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
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::{
	MultiStore,
	tier::{persistent::MultiPersistentTier, point::MultiPointConfig, range::MultiRangeConfig},
};
use reifydb_store_operator::{persistent::PersistentTier, resident::ResidentLimits, store::OperatorStore};
use reifydb_store_single::SingleStore;
use reifydb_transaction::{
	single::SingleTransaction,
	wal::{CommitWal, WalConfig, memory_wal_with_mode, open_wal},
};
use reifydb_value::value::duration::Duration;

#[cfg(all(feature = "column", reifydb_target = "host"))]
use crate::api::column_dir;
use crate::api::{create_memory_store_with, create_sqlite_store_with, multi_sqlite_config, wal_dir};

mod sealed {
	#[cfg(all(feature = "column", reifydb_target = "host"))]
	use super::PathBuf;
	use super::{
		ActorSpawner, Clock, CommitStore, CommitWal, Duration, EventBus, MultiPersistentTier, MultiPointConfig,
		MultiRangeConfig, MultiStore, OperatorStore, PersistentTier, ResidentLimits, SingleStore,
		SingleTransaction, WalConfig,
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
			operator_resident: ResidentLimits,
			operator_flush_interval: Duration,
			single_flush_interval: Duration,
			operator_persistent: Option<PersistentTier>,
			wal: &CommitWal,
			wal_enabled: bool,
			clock: &Clock,
			spawner: &ActorSpawner,
		) -> (MultiStore, SingleStore, OperatorStore, SingleTransaction, EventBus);

		fn refuse_leftover_wal(&self);

		fn open_commit_wal(&self, clock: &Clock, wal_config: WalConfig) -> CommitWal;

		#[cfg(all(feature = "column", reifydb_target = "host"))]
		fn column_dir(&self) -> Option<PathBuf>;
	}
}

pub struct Sqlite(pub(crate) SqliteConfig);

pub struct Memory(pub(crate) ());

pub trait Engine: sealed::Sealed {}

impl Engine for Sqlite {}

impl Engine for Memory {}

impl sealed::Sealed for Sqlite {
	fn open_multi_persistent(&self) -> Option<MultiPersistentTier> {
		Some(MultiPersistentTier::sqlite(multi_sqlite_config(&self.0)))
	}

	fn create_stores(
		&self,
		multi_commit_store: CommitStore,
		multi_persistent: Option<MultiPersistentTier>,
		multi_point: Option<MultiPointConfig>,
		multi_range: Option<MultiRangeConfig>,
		operator_wal_autocheckpoint: u32,
		operator_resident: ResidentLimits,
		operator_flush_interval: Duration,
		single_flush_interval: Duration,
		operator_persistent: Option<PersistentTier>,
		wal: &CommitWal,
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
			operator_resident,
			operator_flush_interval,
			single_flush_interval,
			operator_persistent,
			self.0.clone(),
			wal,
			wal_enabled,
			clock,
			spawner,
		)
	}

	fn refuse_leftover_wal(&self) {
		let dir = wal_dir(&self.0);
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

	fn open_commit_wal(&self, clock: &Clock, wal_config: WalConfig) -> CommitWal {
		let dir = wal_dir(&self.0);
		open_wal(Fs::Host(HostFs::new()), clock.clone(), &dir, wal_config)
			.unwrap_or_else(|err| panic!("commit log at {} failed to open: {err}", dir.display()))
	}

	#[cfg(all(feature = "column", reifydb_target = "host"))]
	fn column_dir(&self) -> Option<PathBuf> {
		Some(column_dir(&self.0))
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
		operator_resident: ResidentLimits,
		operator_flush_interval: Duration,
		_single_flush_interval: Duration,
		operator_persistent: Option<PersistentTier>,
		wal: &CommitWal,
		wal_enabled: bool,
		clock: &Clock,
		spawner: &ActorSpawner,
	) -> (MultiStore, SingleStore, OperatorStore, SingleTransaction, EventBus) {
		create_memory_store_with(
			multi_commit_store,
			operator_resident,
			operator_flush_interval,
			operator_persistent,
			wal,
			wal_enabled,
			clock,
			spawner,
		)
	}

	fn refuse_leftover_wal(&self) {}

	fn open_commit_wal(&self, clock: &Clock, wal_config: WalConfig) -> CommitWal {
		memory_wal_with_mode(clock.clone(), wal_config)
			.unwrap_or_else(|err| panic!("in-memory commit log failed to open: {err}"))
	}

	#[cfg(all(feature = "column", reifydb_target = "host"))]
	fn column_dir(&self) -> Option<PathBuf> {
		None
	}
}
