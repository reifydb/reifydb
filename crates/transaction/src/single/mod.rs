// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;
#[cfg(feature = "testing")]
use std::sync::Mutex;

use crossbeam_skiplist::SkipMap;
use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::{delta::Delta, event::EventBus, interface::WithEventBus};
use reifydb_runtime::sync::rwlock::{ArcRwLock, RwLock};
use reifydb_store_single::SingleStore;

pub mod read;
pub mod write;

use read::{KeyReadLock, SingleReadTransaction};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{clock::Clock, transaction::TransactionContext},
};
use reifydb_value::error::ValueError;
use reifydb_wal::sync::WalMode;
use write::{KeyWriteLock, SingleWriteTransaction};

#[cfg(feature = "testing")]
use crate::counting::OpCounts;
use crate::wal::{CommitWal, memory_wal};

#[derive(Clone)]
pub struct SingleTransaction {
	inner: Arc<SingleTransactionInner>,
}

pub(crate) struct SingleTransactionInner {
	pub(crate) store: RwLock<SingleStore>,
	pub(crate) event_bus: EventBus,
	pub(crate) wal: CommitWal,
	pub(crate) clock: Clock,
	pub(crate) key_locks: SkipMap<EncodedKey, ArcRwLock<()>>,
	#[cfg(feature = "testing")]
	pub(crate) op_counts: Mutex<OpCounts>,
}

impl SingleTransactionInner {
	fn get_or_create_lock(&self, key: &EncodedKey) -> ArcRwLock<()> {
		if let Some(entry) = self.key_locks.get(key) {
			return entry.value().clone();
		}

		self.key_locks.get_or_insert(key.clone(), ArcRwLock::new(())).value().clone()
	}
}

impl SingleTransaction {
	pub fn new(store: SingleStore, event_bus: EventBus, wal: CommitWal, clock: Clock) -> Self {
		Self {
			inner: Arc::new(SingleTransactionInner {
				store: RwLock::new(store),
				event_bus,
				wal,
				clock,
				key_locks: SkipMap::new(),
				#[cfg(feature = "testing")]
				op_counts: Mutex::new(OpCounts::default()),
			}),
		}
	}

	#[cfg(feature = "testing")]
	pub fn op_counts(&self) -> OpCounts {
		self.inner.op_counts.lock().unwrap().clone()
	}

	#[cfg(feature = "testing")]
	pub(crate) fn range_call(&self) {
		self.inner.op_counts.lock().unwrap().range_call();
	}

	pub fn commit_log_enabled(&self) -> bool {
		self.inner.wal.mode() != WalMode::Off
	}

	pub fn sync_commit_log(&self) {
		if let WalMode::Async {
			..
		}
		| WalMode::CheckpointSync = self.inner.wal.mode()
		{
			self.inner.wal.sync().unwrap_or_else(|err| panic!("single commit log failed to sync: {err}"));
		}
	}

	pub fn read_store(&self) -> SingleStore {
		self.inner.store.read().clone()
	}

	pub fn testing() -> Self {
		let actor_system = ActorSystem::testing(Clock::Real);
		let spawner = actor_system.spawner();
		let wal = memory_wal(Clock::Real)
			.unwrap_or_else(|err| panic!("in-memory commit log failed to open: {err}"));
		Self::new(SingleStore::testing_memory(), EventBus::new(&spawner), wal, Clock::Real)
	}

	pub fn with_query<'a, I, F, R>(&self, ctx: &Arc<TransactionContext>, keys: I, f: F) -> Result<R, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
		F: FnOnce(&mut SingleReadTransaction<'_>) -> Result<R, ValueError>,
	{
		let mut tx = self.begin_query(ctx, keys)?;
		f(&mut tx)
	}

	pub fn with_command<'a, I, F, R>(&self, ctx: &Arc<TransactionContext>, keys: I, f: F) -> Result<R, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
		F: FnOnce(&mut SingleWriteTransaction<'_>) -> Result<R, ValueError>,
	{
		let mut tx = self.begin_command(ctx, keys)?;
		let result = f(&mut tx)?;
		tx.commit()?;
		Ok(result)
	}

	pub fn begin_query<'a, I>(
		&self,
		ctx: &Arc<TransactionContext>,
		keys: I,
	) -> Result<SingleReadTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
	{
		let mut keys_vec: Vec<EncodedKey> = keys.into_iter().cloned().collect();
		assert!(
			!keys_vec.is_empty(),
			"SVL transactions must declare keys upfront - empty keysets are not allowed"
		);

		keys_vec.sort();
		keys_vec.dedup();

		let mut locks = Vec::new();
		for key in &keys_vec {
			let lock = self.inner.get_or_create_lock(key);
			locks.push(KeyReadLock::new(lock));
		}

		Ok(SingleReadTransaction {
			inner: &self.inner,
			ctx: ctx.clone(),
			keys: keys_vec,
			_key_locks: locks,
		})
	}

	pub fn begin_command<'a, I>(
		&self,
		ctx: &Arc<TransactionContext>,
		keys: I,
	) -> Result<SingleWriteTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
	{
		self.begin_command_ranged(ctx, keys, Vec::new())
	}

	pub fn begin_command_ranged<'a, I>(
		&self,
		ctx: &Arc<TransactionContext>,
		lock_keys: I,
		ranges: Vec<EncodedKeyRange>,
	) -> Result<SingleWriteTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
	{
		let mut keys_vec: Vec<EncodedKey> = lock_keys.into_iter().cloned().collect();
		assert!(
			!keys_vec.is_empty(),
			"SVL transactions must declare keys upfront - empty keysets are not allowed"
		);

		keys_vec.sort();
		keys_vec.dedup();

		let mut locks = Vec::new();
		for key in &keys_vec {
			let lock = self.inner.get_or_create_lock(key);
			locks.push(KeyWriteLock::new(lock));
		}

		Ok(SingleWriteTransaction::new(&self.inner, ctx.clone(), keys_vec, ranges, locks))
	}
}

impl WithEventBus for SingleTransaction {
	fn event_bus(&self) -> &EventBus {
		&self.inner.event_bus
	}
}

#[cfg(test)]
pub mod tests;
