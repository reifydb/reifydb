// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	ops::{Bound, Deref, DerefMut},
	sync::Arc,
};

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
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{
	TransactionId,
	counting::Counters,
	multi::{
		RangeScope,
		lease::VersionLeaseGuard,
		transaction::{MultiTransaction, read::MultiRange, write::merge::Merge},
		types::TransactionValue,
	},
};

pub mod merge;

pub struct WriteSavepoint(Box<dyn Any + Send + Sync>);

impl WriteSavepoint {
	pub fn new(state: Box<dyn Any + Send + Sync>) -> Self {
		Self(state)
	}

	pub fn into_state(self) -> Box<dyn Any + Send + Sync> {
		self.0
	}
}

pub type BeforeVisible = Box<dyn FnOnce(CommitVersion) + Send + Sync>;

pub trait MultiWriteApi: Any + Send + Sync {
	fn engine(&self) -> MultiTransaction;

	fn id(&self) -> TransactionId;

	fn version(&self) -> CommitVersion;

	fn base_version(&self) -> CommitVersion;

	fn read_as_of_version_exclusive(&mut self, version: CommitVersion);

	fn read_as_of_version_inclusive(&mut self, version: CommitVersion) -> Result<(), ValueError> {
		self.read_as_of_version_exclusive(CommitVersion(version.0 + 1));
		Ok(())
	}

	fn attach_counters(&mut self, counters: Counters);

	fn detach_counters(&mut self);

	fn savepoint(&self) -> WriteSavepoint;

	fn restore_savepoint(&mut self, savepoint: WriteSavepoint);

	fn mark_read(&mut self, key: &TaggedKey);

	fn mark_range(&mut self, range: TaggedKeyBoundRange);

	fn mark_partition_read(&mut self, storage: StorageId, partition: Partition);

	fn mark_write(&mut self, key: &TaggedKey);

	fn reserve_writes(&mut self, additional: usize);

	fn get_committed(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError>;

	fn get_committed_or(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		shown: &[EncodedBytes],
	) -> Result<Vec<EncodedBytes>, ValueError>;

	fn get(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError>;

	fn get_untracked(
		&mut self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError>;

	fn contains(&mut self, ctx: &TransactionContext, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError>;

	fn range(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey>;

	fn range_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StorageRowKey>;

	fn range_partitioned_row(
		&mut self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StoragePartitionedRowKey>;

	fn range_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey>;

	fn range_rev(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey>;

	fn range_rev_untracked(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey>;

	fn range_rev_persistence(
		&mut self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey>;

	fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError>;

	fn set_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes, SetPre)>) -> Result<(), ValueError>;

	fn merge(&mut self, ctx: &TransactionContext, entries: Vec<(TaggedKey, Merge)>) -> Result<(), ValueError>;

	fn remove_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError>;

	fn remove(
		&mut self,
		ctx: &TransactionContext,
		entries: Vec<(TaggedKey, Option<EncodedBytes>)>,
	) -> Result<(), ValueError>;

	fn remove_unobserved_key(&mut self, ctx: &TransactionContext, key: TaggedKey) -> Result<(), ValueError>;

	fn remove_unobserved_with_pre(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError>;

	fn remove_silent(&mut self, keys: Vec<TaggedKey>) -> Result<(), ValueError>;

	fn rollback(&mut self) -> Result<(), ValueError>;

	fn commit(&mut self) -> Result<CommitVersion, ValueError>;

	fn commit_before_publish(
		&mut self,
		before_publish: &mut dyn FnMut(CommitVersion),
	) -> Result<CommitVersion, ValueError>;

	fn commit_before_visible_boxed(&mut self, before_visible: BeforeVisible) -> Result<CommitVersion, ValueError>;

	fn discard(&mut self);

	fn take_self_lease(&mut self) -> Option<VersionLeaseGuard>;
}

pub struct MultiWriteTransaction(Box<dyn MultiWriteApi>);

impl MultiWriteTransaction {
	pub fn new(api: Box<dyn MultiWriteApi>) -> Self {
		Self(api)
	}

	pub fn remove_unobserved<K: Into<TaggedKey> + Clone>(
		&mut self,
		ctx: &TransactionContext,
		key: &K,
	) -> Result<(), ValueError> {
		self.0.remove_unobserved_key(ctx, key.clone().into())
	}

	pub fn commit_with(&mut self, before_publish: impl FnOnce(CommitVersion)) -> Result<CommitVersion, ValueError> {
		let mut before_publish = Some(before_publish);
		self.0.commit_before_publish(&mut |version| {
			if let Some(before_publish) = before_publish.take() {
				before_publish(version)
			}
		})
	}

	pub fn commit_before_visible(
		&mut self,
		before_visible: impl FnOnce(CommitVersion) + Send + Sync + 'static,
	) -> Result<CommitVersion, ValueError> {
		self.0.commit_before_visible_boxed(Box::new(before_visible))
	}
}

impl Deref for MultiWriteTransaction {
	type Target = dyn MultiWriteApi;

	fn deref(&self) -> &Self::Target {
		&*self.0
	}
}

impl DerefMut for MultiWriteTransaction {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut *self.0
	}
}
