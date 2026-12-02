// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	common::CommitVersion,
	execution::ExecutionResult,
	interface::{catalog::storage::StorageId, store::MultiVersionRow},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, params::Params};
use tracing::instrument;

#[cfg(feature = "testing")]
use crate::counting::OpCounts;
use crate::{
	TransactionId,
	dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore},
	multi::{RangeScope, transaction::read::MultiReadTransaction},
	single::{SingleTransaction, read::SingleReadTransaction},
	transaction::{RqlExecutor, ScanLayout, Transaction},
};

pub(crate) mod access_changes;
pub(crate) mod object_changes;

pub struct QueryTransaction {
	pub(crate) multi: MultiReadTransaction,
	pub(crate) single: SingleTransaction,

	context: Arc<TransactionContext>,
	pub layout: ScanLayout,

	pub(crate) executor: Option<Arc<dyn RqlExecutor>>,
	pub(crate) dictionary_allocators: DictionaryAllocatorRegistry,
}

impl QueryTransaction {
	#[instrument(name = "transaction::query::new", level = "debug", skip_all)]
	pub fn new(multi: MultiReadTransaction, single: SingleTransaction, context: Arc<TransactionContext>) -> Self {
		let dictionary_allocators = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
			Arc::new(TransactionContext::system(context.runtime.clone())),
			single.clone(),
		)));
		Self {
			multi,
			single,
			context,
			layout: ScanLayout::Row,
			executor: None,
			dictionary_allocators,
		}
	}

	pub fn context(&self) -> &Arc<TransactionContext> {
		&self.context
	}

	pub(crate) fn set_context(&mut self, context: Arc<TransactionContext>) {
		self.context = context;
	}

	pub fn set_executor(&mut self, executor: Arc<dyn RqlExecutor>) {
		self.executor = Some(executor);
	}

	pub fn set_dictionary_allocators(&mut self, registry: DictionaryAllocatorRegistry) {
		self.dictionary_allocators = registry;
	}

	pub fn dictionary_allocators(&self) -> DictionaryAllocatorRegistry {
		self.dictionary_allocators.clone()
	}

	pub fn rql(&mut self, rql: &str, params: Params) -> ExecutionResult {
		let executor = self.executor.clone().expect("RqlExecutor not set");
		executor.rql(&mut Transaction::Query(self), rql, params)
	}

	#[inline]
	pub fn version(&self) -> CommitVersion {
		self.multi.version()
	}

	#[inline]
	pub fn id(&self) -> TransactionId {
		self.multi.tm.id()
	}

	#[cfg(feature = "testing")]
	pub fn op_counts(&self) -> OpCounts {
		self.multi.op_counts()
	}

	#[inline]
	pub fn get(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		Ok(self.multi
			.get(&self.context, keys)?
			.into_iter()
			.map(|v| v.map(|v| v.into_multi_version_row()))
			.collect())
	}

	#[inline]
	pub fn contains(&mut self, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		self.multi.contains(&self.context, keys)
	}

	#[inline]
	pub fn read_as_of_version_exclusive(&mut self, version: CommitVersion) -> Result<(), ValueError> {
		self.multi.read_as_of_version_exclusive(version);
		Ok(())
	}

	#[inline]
	pub fn range(
		&self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		self.multi.range(&self.context, range, scope, batch_size)
	}

	pub fn range_row(
		&self,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StorageRowKey>, ValueError>> + Send + '_> {
		self.multi.range_row(&self.context, storage, start, end, scope, batch_size)
	}

	#[inline]
	pub fn range_partitioned_row(
		&self,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError>> + Send + '_> {
		self.multi.range_partitioned_row(&self.context, storage, start, end, scope, batch_size)
	}

	#[inline]
	pub fn range_rev(
		&self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		self.multi.range_rev(&self.context, range, scope, batch_size)
	}

	#[instrument(name = "transaction::query::begin_single_query", level = "trace", skip(self, keys))]
	pub fn begin_single_query<'a, I>(&self, keys: I) -> Result<SingleReadTransaction<'_>, ValueError>
	where
		I: IntoIterator<Item = &'a EncodedKey>,
	{
		self.single.begin_query(&self.context, keys)
	}
}
