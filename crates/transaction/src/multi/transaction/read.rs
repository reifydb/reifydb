// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "testing")]
use std::sync::Mutex;
use std::{ops::Bound, sync::Arc};

use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::storage::StorageId,
		store::{MultiVersionBatch, MultiVersionRow},
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::error::ValueError;

use super::{MultiTransaction, manager::TransactionManagerQuery, version::StandardVersionProvider};
#[cfg(feature = "testing")]
use crate::counting::OpCounts;
use crate::{
	TransactionId,
	multi::{RangeScope, lease::VersionLeaseGuard, types::TransactionValue},
};

pub struct MultiReadTransaction {
	pub(crate) engine: MultiTransaction,
	pub(crate) tm: TransactionManagerQuery<StandardVersionProvider>,
	#[allow(dead_code)]
	pub(crate) lease: Option<VersionLeaseGuard>,
	#[cfg(feature = "testing")]
	op_counts: Mutex<OpCounts>,
}

impl MultiReadTransaction {
	pub fn new(
		engine: MultiTransaction,
		id: TransactionId,
		version: Option<CommitVersion>,
	) -> Result<Self, ValueError> {
		let tm = engine.tm.query(id, version)?;
		Ok(Self {
			engine,
			tm,
			lease: None,
			#[cfg(feature = "testing")]
			op_counts: Mutex::default(),
		})
	}

	pub fn new_with_lease(
		engine: MultiTransaction,
		id: TransactionId,
		lease: VersionLeaseGuard,
	) -> Result<Self, ValueError> {
		let version = lease.version();
		let tm = engine.tm.query(id, Some(version))?;
		Ok(Self {
			engine,
			tm,
			lease: Some(lease),
			#[cfg(feature = "testing")]
			op_counts: Mutex::default(),
		})
	}
}

impl MultiReadTransaction {
	pub fn version(&self) -> CommitVersion {
		self.tm.version()
	}

	pub fn read_as_of_version_exclusive(&mut self, version: CommitVersion) {
		self.tm.read_as_of_version_exclusive(version);
	}

	pub fn read_as_of_version_inclusive(&mut self, version: CommitVersion) {
		self.read_as_of_version_exclusive(CommitVersion(version.0 + 1))
	}

	#[cfg(feature = "testing")]
	pub fn op_counts(&self) -> OpCounts {
		self.op_counts.lock().unwrap().clone()
	}

	pub fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		#[cfg(feature = "testing")]
		{
			let mut counts = self.op_counts.lock().unwrap();
			counts.get_call(keys.iter().map(TaggedKey::kind));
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
		#[cfg(feature = "testing")]
		self.op_counts.lock().unwrap().range_call();
		let multi_scope = scope.into_multi(self.tm.version());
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
		#[cfg(feature = "testing")]
		self.op_counts.lock().unwrap().range_call();
		let multi_scope = scope.into_multi(self.tm.version());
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
		#[cfg(feature = "testing")]
		self.op_counts.lock().unwrap().range_call();
		let multi_scope = scope.into_multi(self.tm.version());
		Box::new(self.engine.store.range_partitioned_row(ctx, storage, start, end, multi_scope, batch_size))
	}

	pub fn range_rev(
		&self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		#[cfg(feature = "testing")]
		self.op_counts.lock().unwrap().range_call();
		let multi_scope = scope.into_multi(self.tm.version());
		Box::new(self.engine.store.range_rev(ctx, range.encode(), multi_scope, batch_size))
	}
}

impl Clone for MultiReadTransaction {
	fn clone(&self) -> Self {
		Self {
			engine: self.engine.clone(),
			tm: self.tm.clone(),
			lease: None,
			#[cfg(feature = "testing")]
			op_counts: Mutex::default(),
		}
	}
}
