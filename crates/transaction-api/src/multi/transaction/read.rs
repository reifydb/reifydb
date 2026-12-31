// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	any::Any,
	ops::{Bound, Deref, DerefMut},
	sync::Arc,
};

use reifydb_core::interface::store::{MultiVersionBatch, MultiVersionRow};
use reifydb_model::{
	common::{CommitVersion, progress::CommitProgress},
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
	multi::{RangeScope, types::TransactionValue},
};

pub type MultiRange<'a, K> = Box<dyn Iterator<Item = Result<MultiVersionRow<K>, ValueError>> + Send + 'a>;

pub trait MultiReadApi: Any + Send + Sync {
	fn id(&self) -> TransactionId;

	fn version(&self) -> CommitVersion;

	fn commit_progress(&self) -> Result<CommitProgress, ValueError>;

	fn read_as_of_version_exclusive(&mut self, version: CommitVersion);

	fn read_as_of_version_inclusive(&mut self, version: CommitVersion) {
		self.read_as_of_version_exclusive(CommitVersion(version.0 + 1))
	}

	fn attach_counters(&mut self, counters: Counters);

	fn detach_counters(&mut self);

	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError>;

	fn contains(&self, ctx: &TransactionContext, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError>;

	fn scan(&self, ctx: &Arc<TransactionContext>) -> Result<MultiVersionBatch<TaggedKey>, ValueError>;

	fn range(
		&self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey>;

	fn range_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StorageRowKey>;

	fn range_partitioned_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StoragePartitionedRowKey>;

	fn newest_partitioned_rows(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		partitions: &[Partition],
		scope: RangeScope,
	) -> Result<Vec<Option<MultiVersionRow<StoragePartitionedRowKey>>>, ValueError>;

	fn range_rev(
		&self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey>;

	fn clone_box(&self) -> Box<dyn MultiReadApi>;
}

pub struct MultiReadTransaction(Box<dyn MultiReadApi>);

impl MultiReadTransaction {
	pub fn new(api: Box<dyn MultiReadApi>) -> Self {
		Self(api)
	}
}

impl Deref for MultiReadTransaction {
	type Target = dyn MultiReadApi;

	fn deref(&self) -> &Self::Target {
		&*self.0
	}
}

impl DerefMut for MultiReadTransaction {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut *self.0
	}
}

impl Clone for MultiReadTransaction {
	fn clone(&self) -> Self {
		Self(self.0.clone_box())
	}
}
