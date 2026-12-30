// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc};

use reifydb_core::interface::store::{MultiVersionBatch, MultiVersionRow};
use reifydb_model::{
	common::CommitVersion,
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
	multi::{RangeScope, lease::VersionLeaseGuard, types::TransactionValue},
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use super::{MultiTransactionImpl, manager::TransactionManagerQuery, version::StandardVersionProvider};
use crate::multi::into_multi_scope;

pub struct MultiReadTransactionImpl {
	pub(crate) engine: MultiTransactionImpl,
	pub(crate) tm: TransactionManagerQuery<StandardVersionProvider>,
	#[allow(dead_code)]
	pub(crate) lease: Option<VersionLeaseGuard>,
	counters: Option<Counters>,
}

impl MultiReadTransactionImpl {
	pub fn new(
		engine: MultiTransactionImpl,
		id: TransactionId,
		version: Option<CommitVersion>,
	) -> Result<Self, ValueError> {
		let tm = engine.tm.query(id, version)?;
		Ok(Self {
			engine,
			tm,
			lease: None,
			counters: None,
		})
	}

	pub fn new_with_lease(
		engine: MultiTransactionImpl,
		id: TransactionId,
		lease: VersionLeaseGuard,
	) -> Result<Self, ValueError> {
		let version = lease.version();
		let tm = engine.tm.query(id, Some(version))?;
		Ok(Self {
			engine,
			tm,
			lease: Some(lease),
			counters: None,
		})
	}
}

impl MultiReadTransactionImpl {
	pub fn version(&self) -> CommitVersion {
		self.tm.version()
	}

	pub fn read_as_of_version_exclusive(&mut self, version: CommitVersion) {
		self.tm.read_as_of_version_exclusive(version);
	}

	pub fn read_as_of_version_inclusive(&mut self, version: CommitVersion) {
		self.read_as_of_version_exclusive(CommitVersion(version.0 + 1))
	}

	pub fn attach_counters(&mut self, counters: Counters) {
		self.counters = Some(counters);
	}

	pub fn detach_counters(&mut self) {
		self.counters = None;
	}

	pub fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		if let Some(counters) = &self.counters {
			counters.get_call(keys.iter().map(TaggedKey::kind));
		}
		let version = self.tm.version();
		Ok(self.engine.get(ctx, keys, version)?.into_iter().map(|found| found.map(Into::into)).collect())
	}

	pub fn contains(&self, ctx: &TransactionContext, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		Ok(self.get(ctx, keys)?.iter().map(Option::is_some).collect())
	}

	pub fn scan(&self, ctx: &Arc<TransactionContext>) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
		let items: Vec<_> = self
			.range(ctx, TaggedKeyBoundRange::all(), RangeScope::All, 1024)
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(MultiVersionBatch {
			items,
			has_more: false,
		})
	}

	pub fn range(
		&self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.tm.version());
		Box::new(self.engine.store.range(ctx, range.encode(), multi_scope, batch_size))
	}

	pub fn range_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StorageRowKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.tm.version());
		Box::new(self.engine.store.range_row(ctx, storage, start, end, multi_scope, batch_size))
	}

	pub fn range_partitioned_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.tm.version());
		Box::new(self.engine.store.range_partitioned_row(ctx, storage, start, end, multi_scope, batch_size))
	}

	pub fn newest_partitioned_rows(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		partitions: &[Partition],
		scope: RangeScope,
	) -> Result<Vec<Option<MultiVersionRow<StoragePartitionedRowKey>>>, ValueError> {
		if partitions.is_empty() {
			return Ok(Vec::new());
		}
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.tm.version());
		self.engine.store.newest_partitioned_rows(ctx, storage, partitions, multi_scope)
	}

	pub fn range_rev(
		&self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		if let Some(counters) = &self.counters {
			counters.range_call();
		}
		let multi_scope = into_multi_scope(scope, self.tm.version());
		Box::new(self.engine.store.range_rev(ctx, range.encode(), multi_scope, batch_size))
	}
}

impl Clone for MultiReadTransactionImpl {
	fn clone(&self) -> Self {
		Self {
			engine: self.engine.clone(),
			tm: self.tm.clone(),
			lease: None,
			counters: None,
		}
	}
}
