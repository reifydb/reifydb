// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// This file includes and modifies code from the skipdb project (https://github.com/al8n/skipdb),
// originally licensed under the Apache License, Version 2.0.
// Original copyright:
//   Copyright (c) 2024 Al Liu
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use std::{collections::VecDeque, ops::Deref, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::{event::EventBus, interface::store::WalCheckpoint, wal::lsn::Lsn};
use reifydb_model::{
	common::{CommitVersion, progress::CommitProgress},
	interface::catalog::config::GetConfig,
	key::any::TaggedKey,
	testing::ProfileConfig,
};
use reifydb_runtime::{
	actor::system::{ActorSpawner, ActorSystem},
	context::{
		RuntimeContext,
		clock::{Clock, MockClock},
		rng::Rng,
		spawner::Spawner,
		transaction::TransactionContext,
	},
	version_epoch::VersionEpoch,
};
use reifydb_store_commit::VersionedGetResult;
use reifydb_store_multi::MultiStore;
use reifydb_transaction_api::{
	TransactionId,
	error::TransactionError,
	multi::{
		transaction::{MultiTransaction, MultiTransactionApi},
		types::*,
	},
	wal::{CheckpointedStore, CommitWal},
};
use reifydb_value::value::duration::Duration;
use tracing::{instrument, warn};
use version::{CommitProgressProvider, StandardVersionProvider};

pub(crate) use crate::multi::oracle::Oracle;
use crate::wal::{CommitWalAccess, CommitWalImpl, Recovery, StoreCheckpoint, memory_wal, replay};

pub mod api;
pub mod manager;
pub mod read;
pub mod version;
pub mod write;

use reifydb_transaction_api::multi::lease::{VersionLeaseGuard, VersionLeases};
use reifydb_value::error::ValueError;

use crate::multi::{
	MultiReadTransactionImpl, MultiWriteTransactionImpl, transaction::manager::TransactionManagerQuery,
};

pub struct TransactionManager<L>
where
	L: CommitProgressProvider,
{
	inner: Arc<Oracle<L>>,
}

impl<L> Clone for TransactionManager<L>
where
	L: CommitProgressProvider,
{
	fn clone(&self) -> Self {
		Self {
			inner: self.inner.clone(),
		}
	}
}

impl<L> TransactionManager<L>
where
	L: CommitProgressProvider,
{
	#[allow(clippy::too_many_arguments)]
	#[instrument(
		name = "transaction::manager::new",
		level = "debug",
		skip(versions, spawner, store, clock, version_epoch, rng, config, wal, lsns)
	)]
	pub fn new(
		versions: L,
		spawner: ActorSpawner,
		store: MultiStore,
		clock: Clock,
		version_epoch: VersionEpoch,
		rng: Rng,
		config: Arc<dyn GetConfig>,
		wal: CommitWalImpl,
		lsns: VecDeque<(CommitVersion, Lsn)>,
	) -> Result<Self, ValueError>
	where
		L: 'static,
	{
		let version = versions.next()?;
		let oracle = Oracle::new(versions, spawner, store, clock, version_epoch, rng, config, wal, lsns);
		oracle.query.advance_to(version);
		oracle.command.advance_to(version);
		Ok(Self {
			inner: Arc::new(oracle),
		})
	}

	pub fn spawner(&self) -> ActorSpawner {
		self.inner.spawner()
	}

	pub fn config(&self) -> Arc<dyn GetConfig> {
		self.inner.config()
	}

	pub(crate) fn oracle(&self) -> &Arc<Oracle<L>> {
		&self.inner
	}

	pub fn bootstrapping_completed(&self) {
		self.inner.bootstrapping_completed();
	}

	#[instrument(name = "transaction::manager::version", level = "trace", skip(self))]
	pub fn version(&self) -> Result<CommitVersion, ValueError> {
		self.inner.version()
	}

	pub fn progress(&self) -> Result<CommitProgress, ValueError> {
		self.inner.versions.progress()
	}
}

impl<L> TransactionManager<L>
where
	L: CommitProgressProvider,
{
	#[instrument(name = "transaction::manager::query", level = "trace", skip(self), fields(as_of_version = ?version))]
	pub fn query(
		&self,
		id: TransactionId,
		version: Option<CommitVersion>,
	) -> Result<TransactionManagerQuery<L>, ValueError> {
		Ok(if let Some(version) = version {
			let safe_version = self.inner.version()?;
			if version > safe_version {
				return Err(TransactionError::SnapshotVersionEvicted {
					version,
					cutoff: safe_version,
				}
				.into());
			}
			TransactionManagerQuery::new_time_travel(id, self.clone(), version)
		} else {
			let safe_version = self.inner.query.register_in_flight_with(|| self.inner.version())?;
			TransactionManagerQuery::new_current(id, self.clone(), safe_version)
		})
	}

	pub fn begin_commit(&self, version: CommitVersion) {
		self.inner.command.register_in_flight(version);
	}

	pub fn done_commit(&self, version: CommitVersion) {
		self.inner.done_commit(version);
	}

	#[instrument(name = "transaction::manager::done_until", level = "trace", skip(self))]
	pub fn done_until(&self) -> CommitVersion {
		self.inner.command.done_until()
	}

	#[instrument(name = "transaction::manager::query_done_until", level = "trace", skip(self))]
	pub fn query_done_until(&self) -> CommitVersion {
		self.inner.query.done_until()
	}

	#[instrument(name = "transaction::manager::wait_for_mark_timeout", level = "trace", skip(self))]
	pub fn wait_for_mark_timeout(&self, version: CommitVersion, timeout: Duration) -> bool {
		self.inner.command.wait_for_mark_timeout(version, timeout)
	}

	pub fn notify_on_mark(&self, version: CommitVersion, callback: Box<dyn FnOnce() + Send>) {
		self.inner.command.notify_on_mark(version, callback);
	}

	pub fn leases(&self) -> Arc<VersionLeases> {
		self.inner.leases.clone()
	}

	pub fn acquire_version_lease(&self, version: CommitVersion) -> Result<VersionLeaseGuard, ValueError> {
		self.inner.leases.try_acquire_at(version, &self.inner.query)
	}

	pub fn acquire_cutoff_lease(&self) -> Result<VersionLeaseGuard, ValueError> {
		self.inner.leases.try_acquire_at_cutoff(&self.inner.query)
	}

	pub fn restore_lease(&self, version: CommitVersion) -> VersionLeaseGuard {
		self.inner.leases.restore_at(version)
	}

	pub fn acquire_current_snapshot_lease(&self) -> Result<(CommitVersion, VersionLeaseGuard), ValueError> {
		let oracle = self.inner.clone();
		let (guard, version) = oracle.leases.try_acquire_with(|| {
			let version = oracle.version()?;
			let qdu = oracle.query.done_until();
			Ok((version, qdu, version))
		})?;
		Ok((version, guard))
	}
}

pub struct MultiTransactionImpl(Arc<MultiTransactionInner>);

pub struct MultiTransactionInner {
	pub(crate) tm: TransactionManager<StandardVersionProvider>,
	pub(crate) store: MultiStore,
	pub(crate) event_bus: EventBus,
	pub(crate) commit_wal: CommitWal,
}

impl Deref for MultiTransactionImpl {
	type Target = MultiTransactionInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Clone for MultiTransactionImpl {
	fn clone(&self) -> Self {
		Self(self.0.clone())
	}
}

impl MultiTransactionInner {
	#[allow(clippy::too_many_arguments)]
	fn new(
		store: MultiStore,
		event_bus: EventBus,
		spawner: ActorSpawner,
		clock: Clock,
		version_epoch: VersionEpoch,
		rng: Rng,
		config: Arc<dyn GetConfig>,
		wal: CommitWalImpl,
		recovery: Recovery,
	) -> Result<Self, ValueError> {
		let commit_wal = CommitWal::new(Arc::new(CommitWalAccess::new(wal.clone())));
		let version_provider = StandardVersionProvider::new(recovery.last, wal.clone());
		let tm = TransactionManager::new(
			version_provider,
			spawner,
			store.clone(),
			clock,
			version_epoch,
			rng,
			config,
			wal,
			recovery.lsns,
		)?;

		Ok(Self {
			tm,
			store,
			event_bus,
			commit_wal,
		})
	}

	pub fn spawner(&self) -> ActorSpawner {
		self.tm.spawner()
	}

	pub fn bootstrapping_completed(&self) {
		self.tm.bootstrapping_completed();
	}

	pub fn oracle_window_count(&self) -> usize {
		self.tm.oracle().window_count()
	}
}

impl MultiTransactionImpl {
	pub fn testing() -> Self {
		let actor_system = ActorSystem::testing(Clock::testing());
		let spawner = actor_system.spawner();
		actor_system.detach();
		let multi_store = MultiStore::testing_memory_on(spawner.clone(), spawner.clock().clone());
		let event_bus = EventBus::new(&spawner);

		let config = Arc::new(ProfileConfig);
		let clock = Clock::Mock(MockClock::from_millis(1000));
		let wal = memory_wal(clock.clone()).expect("failed to create testing commit log");
		let recovery = replay(&wal, multi_store.commit(), CommitVersion(0), CommitVersion(0));

		Self::new(
			multi_store,
			event_bus,
			spawner,
			clock,
			VersionEpoch::new(),
			Rng::seeded(42),
			config,
			wal,
			recovery,
		)
		.expect("failed to create testing MultiTransactionImpl")
	}
}

impl MultiTransactionImpl {
	#[instrument(
		name = "transaction::new",
		level = "debug",
		skip(store, event_bus, spawner, clock, version_epoch, rng, config, wal, recovery)
	)]
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		store: MultiStore,
		event_bus: EventBus,
		spawner: ActorSpawner,
		clock: Clock,
		version_epoch: VersionEpoch,
		rng: Rng,
		config: Arc<dyn GetConfig>,
		wal: CommitWalImpl,
		recovery: Recovery,
	) -> Result<Self, ValueError> {
		Ok(Self(Arc::new(MultiTransactionInner::new(
			store,
			event_bus,
			spawner,
			clock,
			version_epoch,
			rng,
			config,
			wal,
			recovery,
		)?)))
	}

	pub fn api(&self) -> Arc<dyn MultiTransactionApi> {
		self.0.clone()
	}

	pub fn handle(&self) -> MultiTransaction {
		MultiTransaction::new(self.api())
	}
}

impl MultiTransactionInner {
	pub fn config(&self) -> Arc<dyn GetConfig> {
		self.tm.config()
	}

	pub fn stop_commits(&self) -> Result<CommitVersion, ValueError> {
		self.tm.oracle().stop_commits()
	}

	pub fn wal(&self) -> &CommitWalImpl {
		&self.tm.oracle().wal
	}

	pub fn store_checkpoint(&self, store: CheckpointedStore) -> Result<Arc<dyn WalCheckpoint>, ValueError> {
		let oracle = self.tm.oracle();
		let log_floor = oracle.wal.floor(store.log_floor_name()).unwrap_or_else(|err| {
			panic!("commit log floor {} could not be taken: {err}", store.log_floor_name())
		});
		Ok(Arc::new(StoreCheckpoint::new(Arc::downgrade(oracle.shared()), log_floor)))
	}

	#[instrument(name = "transaction::query_done_until", level = "trace", skip(self))]
	pub fn query_done_until(&self) -> CommitVersion {
		self.tm.query_done_until()
	}
}

impl MultiTransactionInner {
	pub fn runtime_context(&self) -> RuntimeContext {
		let oracle = self.tm.oracle();
		RuntimeContext::builder(Spawner::inline())
			.clock(oracle.clock().clone())
			.rng(oracle.rng().clone())
			.version_epoch(VersionEpoch::new())
			.build()
	}

	pub fn generate_transaction_id(&self) -> TransactionId {
		let oracle = self.tm.oracle();
		TransactionId::generate(oracle.clock(), oracle.rng())
	}

	#[instrument(name = "transaction::version", level = "trace", skip(self))]
	pub fn version(&self) -> Result<CommitVersion, ValueError> {
		self.tm.version()
	}
}

impl MultiTransactionImpl {
	#[instrument(name = "transaction::begin_query", level = "trace", skip(self))]
	pub fn begin_query(&self, id: TransactionId) -> Result<MultiReadTransactionImpl, ValueError> {
		MultiReadTransactionImpl::new(self.clone(), id, None)
	}

	#[instrument(name = "transaction::begin_query_at_version", level = "trace", skip(self, lease), fields(version = %lease.version().0))]
	pub fn begin_query_at_version(
		&self,
		id: TransactionId,
		lease: &VersionLeaseGuard,
	) -> Result<MultiReadTransactionImpl, ValueError> {
		MultiReadTransactionImpl::new_with_lease(self.clone(), id, lease.clone())
	}
}

impl MultiTransactionInner {
	pub fn acquire_version_lease(&self, version: CommitVersion) -> Result<VersionLeaseGuard, ValueError> {
		self.tm.acquire_version_lease(version)
	}

	pub fn acquire_cutoff_lease(&self) -> Result<VersionLeaseGuard, ValueError> {
		self.tm.acquire_cutoff_lease()
	}

	pub fn restore_lease(&self, version: CommitVersion) -> VersionLeaseGuard {
		self.tm.restore_lease(version)
	}

	pub fn acquire_current_snapshot_lease(&self) -> Result<(CommitVersion, VersionLeaseGuard), ValueError> {
		self.tm.acquire_current_snapshot_lease()
	}

	pub fn leases(&self) -> Arc<VersionLeases> {
		self.tm.leases()
	}
}

impl MultiTransactionImpl {
	#[instrument(name = "transaction::begin_command", level = "trace", skip(self))]
	pub fn begin_command(&self, id: TransactionId) -> Result<MultiWriteTransactionImpl, ValueError> {
		MultiWriteTransactionImpl::new(self.clone(), id)
	}
}

impl MultiTransactionInner {
	#[instrument(name = "transaction::get", level = "trace", skip(self, ctx, keys), fields(keys = keys.len(), version = version.0))]
	pub fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<Vec<Option<Committed>>, ValueError> {
		let encoded: Vec<EncodedKey> = keys.iter().map(TaggedKey::encode).collect();
		let found = self.store.get_versioned(ctx, &encoded, version)?;
		Ok(keys.iter()
			.zip(&encoded)
			.map(|(key, encoded)| match found.get(encoded) {
				Some(VersionedGetResult::Value {
					value,
					version,
				}) => Some(Committed {
					key: key.clone(),
					bytes: EncodedBytes(value.clone()),
					version: *version,
				}),
				_ => None,
			})
			.collect())
	}

	pub fn store(&self) -> &MultiStore {
		&self.store
	}
}

#[allow(clippy::too_many_arguments)]
pub fn new_multi_transaction(
	store: MultiStore,
	event_bus: EventBus,
	spawner: ActorSpawner,
	clock: Clock,
	version_epoch: VersionEpoch,
	rng: Rng,
	config: Arc<dyn GetConfig>,
	wal: CommitWalImpl,
	recovery: Recovery,
) -> Result<MultiTransaction, ValueError> {
	Ok(MultiTransactionImpl::new(store, event_bus, spawner, clock, version_epoch, rng, config, wal, recovery)?
		.handle())
}

pub fn testing_multi_transaction() -> MultiTransaction {
	MultiTransactionImpl::testing().handle()
}
