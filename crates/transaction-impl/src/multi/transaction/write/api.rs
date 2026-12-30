// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::Any, ops::Bound, sync::Arc};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	common::CommitVersion,
	delta::SetPre,
	interface::catalog::storage::StorageId,
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{
	TransactionId,
	counting::Counters,
	multi::{
		RangeScope,
		lease::VersionLeaseGuard,
		transaction::{
			MultiTransaction,
			read::MultiRange,
			write::{BeforeVisible, MultiWriteApi, MultiWriteTransaction, WriteSavepoint, merge::Merge},
		},
		types::TransactionValue,
	},
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::multi::{
	pending::PendingWrites,
	transaction::write::{MultiWriteTransactionImpl, WriteSavepointImpl},
};

impl MultiWriteApi for MultiWriteTransactionImpl {
	fn engine(&self) -> MultiTransaction {
		self.engine.handle()
	}

	fn id(&self) -> TransactionId {
		MultiWriteTransactionImpl::id(self)
	}

	fn version(&self) -> CommitVersion {
		MultiWriteTransactionImpl::version(self)
	}

	fn base_version(&self) -> CommitVersion {
		MultiWriteTransactionImpl::base_version(self)
	}

	fn read_as_of_version_exclusive(&mut self, version: CommitVersion) {
		MultiWriteTransactionImpl::read_as_of_version_exclusive(self, version)
	}

	fn attach_counters(&mut self, counters: Counters) {
		self.counters = Some(counters);
	}

	fn detach_counters(&mut self) {
		self.counters = None;
	}

	fn savepoint(&self) -> WriteSavepoint {
		WriteSavepoint::new(Box::new(MultiWriteTransactionImpl::savepoint(self)))
	}

	fn restore_savepoint(&mut self, savepoint: WriteSavepoint) {
		let state = savepoint
			.into_state()
			.downcast::<WriteSavepointImpl>()
			.unwrap_or_else(|_| panic!("the savepoint was taken from the write transaction of this crate"));
		MultiWriteTransactionImpl::restore_savepoint(self, *state)
	}

	fn mark_read(&mut self, key: &TaggedKey) {
		MultiWriteTransactionImpl::mark_read(self, key)
	}

	fn mark_range(&mut self, range: TaggedKeyBoundRange) {
		MultiWriteTransactionImpl::mark_range(self, range)
	}

	fn mark_partition_read(&mut self, storage: StorageId, partition: Partition) {
		MultiWriteTransactionImpl::mark_partition_read(self, storage, partition)
	}

	fn mark_write(&mut self, key: &TaggedKey) {
		MultiWriteTransactionImpl::mark_write(self, key)
	}

	fn reserve_writes(&mut self, additional: usize) {
		MultiWriteTransactionImpl::reserve_writes(self, additional)
	}

	fn get_committed(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		MultiWriteTransactionImpl::get_committed(self, ctx, keys)
	}

	fn get_committed_or(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		shown: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError> {
		MultiWriteTransactionImpl::get_committed_or(self, ctx, keys, shown)
	}

	fn get(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		MultiWriteTransactionImpl::get(self, ctx, keys)
	}

	fn get_untracked(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		MultiWriteTransactionImpl::get_untracked(self, ctx, keys)
	}

	fn contains(&mut self, ctx: &TransactionContext, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		MultiWriteTransactionImpl::contains(self, ctx, keys)
	}

	fn range(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey> {
		MultiWriteTransactionImpl::range(self, ctx, range, scope, batch_size)
	}

	fn range_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StorageRowKey> {
		MultiWriteTransactionImpl::range_row(self, ctx, storage, start, end, scope, batch_size)
	}

	fn range_partitioned_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StoragePartitionedRowKey> {
		MultiWriteTransactionImpl::range_partitioned_row(self, ctx, storage, start, end, scope, batch_size)
	}

	fn range_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey> {
		MultiWriteTransactionImpl::range_persistence(self, ctx, range, scope, batch_size)
	}

	fn range_rev(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey> {
		MultiWriteTransactionImpl::range_rev(self, ctx, range, scope, batch_size)
	}

	fn range_rev_untracked(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey> {
		MultiWriteTransactionImpl::range_rev_untracked(self, ctx, range, scope, batch_size)
	}

	fn range_rev_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey> {
		MultiWriteTransactionImpl::range_rev_persistence(self, ctx, range, scope, batch_size)
	}

	fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::set(self, entries)
	}

	fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::set_with_pre(self, entries)
	}

	fn merge(&mut self, ctx: &TransactionContext, entries: Vec<(TaggedKey, Merge)>) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::merge(self, ctx, entries)
	}

	fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::remove_with_pre(self, entries)
	}

	fn remove(
		&mut self,
		ctx: &TransactionContext,
		entries: Vec<(TaggedKey, Option<EncodedBytes>)>,
	) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::remove(self, ctx, entries)
	}

	fn remove_unobserved_key(&mut self, ctx: &TransactionContext, key: TaggedKey) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::remove_unobserved(self, ctx, &key)
	}

	fn remove_unobserved_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::remove_unobserved_with_pre(self, entries)
	}

	fn remove_silent(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::remove_silent(self, keys)
	}

	fn rollback(&mut self) -> Result<(), ValueError> {
		MultiWriteTransactionImpl::rollback(self)
	}

	fn commit(&mut self) -> Result<CommitVersion, ValueError> {
		MultiWriteTransactionImpl::commit(self)
	}

	fn commit_before_publish(
		&mut self,
		before_publish: &mut dyn FnMut(CommitVersion),
	) -> Result<CommitVersion, ValueError> {
		MultiWriteTransactionImpl::commit_with(self, before_publish)
	}

	fn commit_before_visible_boxed(&mut self, before_visible: BeforeVisible) -> Result<CommitVersion, ValueError> {
		MultiWriteTransactionImpl::commit_before_visible(self, before_visible)
	}

	fn discard(&mut self) {
		MultiWriteTransactionImpl::discard(self)
	}

	fn take_self_lease(&mut self) -> Option<VersionLeaseGuard> {
		MultiWriteTransactionImpl::take_self_lease(self)
	}
}

pub trait MultiWriteStorage {
	fn pending_writes(&self) -> &PendingWrites;
}

impl MultiWriteStorage for MultiWriteTransaction {
	fn pending_writes(&self) -> &PendingWrites {
		let api: &dyn Any = &**self;
		api.downcast_ref::<MultiWriteTransactionImpl>()
			.expect("the write transaction handle wraps the write transaction of this crate")
			.pending_writes()
	}
}
