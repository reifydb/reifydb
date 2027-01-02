// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::Any, sync::Arc};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::{
	event::EventBus,
	interface::{
		WithEventBus,
		store::{
			SingleVersionBatch, SingleVersionGet, SingleVersionRange, SingleVersionRangeRev,
			SingleVersionRow,
		},
	},
	wal::lsn::Lsn,
};
use reifydb_model::delta::Delta;
use reifydb_runtime::{context::transaction::TransactionContext, sync::rwlock::ArcRwLock};
use reifydb_value::error::ValueError;

pub mod read;
pub mod write;

use read::{KeyReadLock, SingleReadTransaction};
use write::{KeyWriteLock, SingleWriteTransaction};

use crate::counting::Counters;

pub trait SingleReadStore: SingleVersionGet + SingleVersionRange + SingleVersionRangeRev + Any + 'static {}

impl<T> SingleReadStore for T where T: SingleVersionGet + SingleVersionRange + SingleVersionRangeRev + Any + 'static {}

#[derive(Clone)]
pub struct SingleStoreRead(Arc<dyn SingleReadStore>);

impl SingleStoreRead {
	pub fn new(store: Arc<dyn SingleReadStore>) -> Self {
		Self(store)
	}
}

impl SingleVersionGet for SingleStoreRead {
	#[inline]
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError> {
		self.0.get(ctx, keys)
	}
}

impl SingleVersionRange for SingleStoreRead {
	#[inline]
	fn range_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError> {
		self.0.range_batch(ctx, range, batch_size)
	}
}

impl SingleVersionRangeRev for SingleStoreRead {
	#[inline]
	fn range_rev_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError> {
		self.0.range_rev_batch(ctx, range, batch_size)
	}
}

pub trait SingleTransactionApi: Any + Send + Sync {
	fn event_bus(&self) -> &EventBus;

	fn key_lock(&self, key: &EncodedKey) -> ArcRwLock<()>;

	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError>;

	fn commit(&self, deltas: Vec<Delta>) -> Result<Lsn, ValueError>;

	fn make_durable(&self, lsn: Lsn) -> Result<(), ValueError>;

	fn commit_log_enabled(&self) -> bool;

	fn sync_commit_log(&self);

	fn stop_commits(&self);

	fn read_store(&self) -> SingleStoreRead;
}

#[derive(Clone)]
pub struct SingleTransaction {
	inner: Arc<dyn SingleTransactionApi>,
	counters: Option<Counters>,
}

impl SingleTransaction {
	pub fn new(api: Arc<dyn SingleTransactionApi>) -> Self {
		Self {
			inner: api,
			counters: None,
		}
	}

	pub fn api(&self) -> &dyn SingleTransactionApi {
		&*self.inner
	}

	pub fn attach_counters(&mut self, counters: Counters) {
		self.counters = Some(counters);
	}

	pub fn detach_counters(&mut self) {
		self.counters = None;
	}

	pub(crate) fn range_call(&self) {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
	}

	pub fn commit_log_enabled(&self) -> bool {
		self.inner.commit_log_enabled()
	}

	pub fn sync_commit_log(&self) {
		self.inner.sync_commit_log()
	}

	pub fn stop_commits(&self) {
		self.inner.stop_commits()
	}

	pub fn read_store(&self) -> SingleStoreRead {
		self.inner.read_store()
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
			let lock = self.inner.key_lock(key);
			locks.push(KeyReadLock::new(lock));
		}

		Ok(SingleReadTransaction {
			inner: &*self.inner,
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
			let lock = self.inner.key_lock(key);
			locks.push(KeyWriteLock::new(lock));
		}

		Ok(SingleWriteTransaction::new(
			&*self.inner,
			ctx.clone(),
			keys_vec,
			ranges,
			locks,
			self.counters.clone(),
		))
	}
}

impl WithEventBus for SingleTransaction {
	fn event_bus(&self) -> &EventBus {
		self.inner.event_bus()
	}
}
