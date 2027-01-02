// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::Any, sync::Arc};

use crossbeam_skiplist::SkipMap;
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	event::EventBus,
	interface::store::{SingleVersionGet, SingleVersionRow},
	wal::{SingleRecord, lsn::Lsn, sync::WalMode},
};
use reifydb_model::{delta::Delta, return_internal_error};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{clock::Clock, transaction::TransactionContext},
	sync::rwlock::{ArcRwLock, RwLock},
};
use reifydb_store_single::SingleStore;
use reifydb_transaction_api::{
	error::TransactionError,
	single::{SingleStoreRead, SingleTransaction, SingleTransactionApi},
};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};

use crate::wal::{CommitWalImpl, check_record_size, memory_wal};

pub struct SingleTransactionImpl {
	store: RwLock<SingleStore>,
	reader: SingleStoreRead,
	event_bus: EventBus,
	wal: CommitWalImpl,
	clock: Clock,
	key_locks: SkipMap<EncodedKey, ArcRwLock<()>>,
	commits_stopped: RwLock<bool>,
}

impl SingleTransactionImpl {
	pub fn new(store: SingleStore, event_bus: EventBus, wal: CommitWalImpl, clock: Clock) -> Self {
		Self {
			reader: SingleStoreRead::new(Arc::new(store.clone())),
			store: RwLock::new(store),
			event_bus,
			wal,
			clock,
			key_locks: SkipMap::new(),
			commits_stopped: RwLock::new(false),
		}
	}

	pub fn store(&self) -> SingleStore {
		self.store.read().clone()
	}
}

impl SingleTransactionApi for SingleTransactionImpl {
	fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}

	fn key_lock(&self, key: &EncodedKey) -> ArcRwLock<()> {
		if let Some(entry) = self.key_locks.get(key) {
			return entry.value().clone();
		}

		self.key_locks.get_or_insert(key.clone(), ArcRwLock::new(())).value().clone()
	}

	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError> {
		let store = self.store.read().clone();
		SingleVersionGet::get(&store, ctx, keys)
	}

	fn commit(&self, deltas: Vec<Delta>) -> Result<Lsn, ValueError> {
		let mut encoded = Vec::new();
		SingleRecord::encode_deltas(&deltas, &mut encoded);
		check_record_size(&self.wal, &encoded)?;
		let lsn = {
			let commits_stopped = self.commits_stopped.read();
			if *commits_stopped {
				return Err(TransactionError::ShuttingDown.into());
			}
			let store = self.store.write();
			let _in_flight = store.begin_commit();
			let lsn = self
				.wal
				.append_encoded(self.clock.now(), SingleRecord::KIND, encoded)
				.unwrap_or_else(|err| {
					panic!(
						"single commit of {} deltas failed to append to the commit log: {err}",
						deltas.len()
					)
				});
			if let Err(err) = store.commit_logged(CowVec::new(deltas), lsn) {
				panic!("single commit is in the commit log but failed to install in the store: {err}");
			}
			lsn
		};
		if self.wal.mode() == WalMode::Sync && self.wal.durable() < Some(lsn) {
			self.wal.sync().unwrap_or_else(|err| {
				panic!("single commit at lsn {} failed to flush the commit log: {err}", lsn.as_u64())
			});
		}
		self.wal.relieve().unwrap_or_else(|err| {
			panic!("single commit at lsn {} failed to write the queued commit log: {err}", lsn.as_u64())
		});
		Ok(lsn)
	}

	fn make_durable(&self, lsn: Lsn) -> Result<(), ValueError> {
		match self.wal.mode() {
			WalMode::Sync => {}
			WalMode::Async {
				..
			}
			| WalMode::CheckpointSync => {
				if self.wal.durable() < Some(lsn) {
					self.wal.sync().unwrap_or_else(|err| {
						panic!(
							"durable single commit at lsn {} failed to flush the commit log: {err}",
							lsn.as_u64()
						)
					});
				}
			}
			WalMode::Off => {
				let commits_stopped = self.commits_stopped.read();
				if *commits_stopped {
					return Err(TransactionError::ShuttingDown.into());
				}
				let store = self.store.read().clone();
				if !store.flush_pending_blocking() {
					return_internal_error!(
						"durable single commit at lsn {} did not reach the single store",
						lsn.as_u64()
					);
				}
			}
		}
		Ok(())
	}

	fn commit_log_enabled(&self) -> bool {
		self.wal.mode() != WalMode::Off
	}

	fn sync_commit_log(&self) {
		if let WalMode::Async {
			..
		}
		| WalMode::CheckpointSync = self.wal.mode()
		{
			self.wal.sync().unwrap_or_else(|err| panic!("single commit log failed to sync: {err}"));
		}
	}

	fn stop_commits(&self) {
		*self.commits_stopped.write() = true;
	}

	fn read_store(&self) -> SingleStoreRead {
		let _held = self.store.read();
		self.reader.clone()
	}
}

pub fn new_single_transaction(
	store: SingleStore,
	event_bus: EventBus,
	wal: CommitWalImpl,
	clock: Clock,
) -> SingleTransaction {
	SingleTransaction::new(Arc::new(SingleTransactionImpl::new(store, event_bus, wal, clock)))
}

pub fn testing_single_transaction() -> SingleTransaction {
	let actor_system = ActorSystem::testing(Clock::testing());
	let spawner = actor_system.spawner();
	actor_system.detach();
	let wal = memory_wal(Clock::Real).unwrap_or_else(|err| panic!("in-memory commit log failed to open: {err}"));
	new_single_transaction(SingleStore::testing_memory(), EventBus::new(&spawner), wal, Clock::Real)
}

pub trait SingleStorage {
	fn store(&self) -> SingleStore;
}

impl SingleStorage for SingleTransaction {
	fn store(&self) -> SingleStore {
		single_impl_of(self).store()
	}
}

fn single_impl_of(single: &SingleTransaction) -> &SingleTransactionImpl {
	let api: &dyn Any = single.api();
	api.downcast_ref::<SingleTransactionImpl>()
		.expect("the single transaction handle wraps the single transaction of this crate")
}

#[cfg(test)]
pub mod tests;
