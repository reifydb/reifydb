// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::Arc};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	common::{CommitVersion, progress::CommitProgress},
	execution::ExecutionResult,
	interface::catalog::storage::StorageId,
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, params::Params};
use tracing::instrument;

use crate::{
	TransactionId,
	counting::Counters,
	dictionary::{DictionaryAllocatorRegistry, store::SingleDictionaryStore},
	multi::{RangeScope, transaction::read::MultiReadTransaction},
	single::{SingleTransaction, read::SingleReadTransaction},
	transaction::{RqlExecutor, Transaction},
};

pub(crate) mod access_changes;
pub(crate) mod object_changes;

pub struct QueryTransaction {
	pub(crate) multi: MultiReadTransaction,
	pub(crate) single: SingleTransaction,

	context: Arc<TransactionContext>,

	pub(crate) executor: Option<Arc<dyn RqlExecutor>>,
	pub(crate) dictionary_allocators: DictionaryAllocatorRegistry,
}

impl QueryTransaction {
	#[instrument(name = "transaction::query::new", level = "trace", skip_all)]
	pub fn new(multi: MultiReadTransaction, single: SingleTransaction, context: Arc<TransactionContext>) -> Self {
		let dictionary_allocators = DictionaryAllocatorRegistry::new(Arc::new(SingleDictionaryStore::new(
			Arc::new(TransactionContext::system(context.runtime.clone())),
			single.clone(),
		)));
		Self {
			multi,
			single,
			context,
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

	pub fn commit_progress(&self) -> Result<CommitProgress, ValueError> {
		self.multi.commit_progress()
	}

	#[inline]
	pub fn id(&self) -> TransactionId {
		self.multi.id()
	}

	pub fn attach_counters(&mut self, counters: Counters) {
		self.multi.attach_counters(counters.clone());
		self.single.attach_counters(counters);
	}

	pub fn detach_counters(&mut self) {
		self.multi.detach_counters();
		self.single.detach_counters();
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
