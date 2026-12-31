// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::Any, ops::Bound, sync::Arc};

use reifydb_core::{
	event::EventBus,
	interface::store::{MultiVersionBatch, MultiVersionRow, WalCheckpoint},
	util::ioc::IocContainer,
};
use reifydb_model::{
	common::{CommitVersion, progress::CommitProgress},
	interface::catalog::{config::GetConfig, storage::StorageId},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
};
use reifydb_store_multi::MultiStore;
use reifydb_transaction_api::{
	TransactionId,
	commit::DeferredFlowCommit,
	counting::Counters,
	interceptor::{chain::InterceptorChain, transaction::PostCommitInterceptor},
	multi::{
		RangeScope,
		lease::{VersionLeaseGuard, VersionLeases},
		transaction::{
			MultiTransaction, MultiTransactionApi,
			read::{MultiRange, MultiReadApi, MultiReadTransaction},
			write::MultiWriteTransaction,
		},
		types::{Committed, TransactionValue},
	},
	wal::{CheckpointedStore, CommitWal},
};
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, partition::Partition},
};

use crate::{
	commit::DeferredFlowCommitImpl,
	multi::transaction::{MultiTransactionImpl, MultiTransactionInner, read::MultiReadTransactionImpl},
	wal::CommitWalImpl,
};

impl MultiTransactionApi for MultiTransactionInner {
	fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}

	fn current_version(&self) -> Result<CommitVersion, ValueError> {
		MultiTransactionInner::current_version(self)
	}

	fn commit_progress(&self) -> Result<CommitProgress, ValueError> {
		MultiTransactionInner::commit_progress(self)
	}

	fn sync_commit_log(&self) {
		MultiTransactionInner::sync_commit_log(self)
	}

	fn done_until(&self) -> CommitVersion {
		MultiTransactionInner::done_until(self)
	}

	fn wait_for_mark_timeout(&self, version: CommitVersion, timeout: Duration) -> bool {
		MultiTransactionInner::wait_for_mark_timeout(self, version, timeout)
	}

	fn notify_on_mark(&self, version: CommitVersion, callback: Box<dyn FnOnce() + Send>) {
		MultiTransactionInner::notify_on_mark(self, version, callback)
	}

	fn oracle_window_count(&self) -> usize {
		MultiTransactionInner::oracle_window_count(self)
	}

	fn spawner(&self) -> ActorSpawner {
		MultiTransactionInner::spawner(self)
	}

	fn config(&self) -> Arc<dyn GetConfig> {
		MultiTransactionInner::config(self)
	}

	fn stop_commits(&self) -> Result<CommitVersion, ValueError> {
		MultiTransactionInner::stop_commits(self)
	}

	fn bootstrapping_completed(&self) {
		MultiTransactionInner::bootstrapping_completed(self)
	}

	fn commit_wal(&self) -> &CommitWal {
		&self.commit_wal
	}

	fn store_checkpoint(&self, store: CheckpointedStore) -> Result<Arc<dyn WalCheckpoint>, ValueError> {
		MultiTransactionInner::store_checkpoint(self, store)
	}

	fn clear_flush_floor(&self) {
		self.store.clear_flush_floor()
	}

	fn query_done_until(&self) -> CommitVersion {
		MultiTransactionInner::query_done_until(self)
	}

	fn runtime_context(&self) -> RuntimeContext {
		MultiTransactionInner::runtime_context(self)
	}

	fn generate_transaction_id(&self) -> TransactionId {
		MultiTransactionInner::generate_transaction_id(self)
	}

	fn version(&self) -> Result<CommitVersion, ValueError> {
		MultiTransactionInner::version(self)
	}

	fn open_query(self: Arc<Self>, id: TransactionId) -> Result<MultiReadTransaction, ValueError> {
		Ok(MultiReadTransaction::new(Box::new(MultiTransactionImpl(self).begin_query(id)?)))
	}

	fn open_query_at_version(
		self: Arc<Self>,
		id: TransactionId,
		lease: &VersionLeaseGuard,
	) -> Result<MultiReadTransaction, ValueError> {
		Ok(MultiReadTransaction::new(Box::new(MultiTransactionImpl(self).begin_query_at_version(id, lease)?)))
	}

	fn open_command(self: Arc<Self>, id: TransactionId) -> Result<MultiWriteTransaction, ValueError> {
		Ok(MultiWriteTransaction::new(Box::new(MultiTransactionImpl(self).begin_command(id)?)))
	}

	fn open_deferred_flow_commit(
		self: Arc<Self>,
		post_commit: InterceptorChain<dyn PostCommitInterceptor + Send + Sync>,
		marker_source: Option<(IocContainer, Clock)>,
	) -> Result<DeferredFlowCommit, ValueError> {
		Ok(DeferredFlowCommit::from_api(Box::new(DeferredFlowCommitImpl::new(
			MultiTransactionImpl(self),
			post_commit,
			marker_source,
		)?)))
	}

	fn acquire_version_lease(&self, version: CommitVersion) -> Result<VersionLeaseGuard, ValueError> {
		MultiTransactionInner::acquire_version_lease(self, version)
	}

	fn acquire_cutoff_lease(&self) -> Result<VersionLeaseGuard, ValueError> {
		MultiTransactionInner::acquire_cutoff_lease(self)
	}

	fn restore_lease(&self, version: CommitVersion) -> VersionLeaseGuard {
		MultiTransactionInner::restore_lease(self, version)
	}

	fn acquire_current_snapshot_lease(&self) -> Result<(CommitVersion, VersionLeaseGuard), ValueError> {
		MultiTransactionInner::acquire_current_snapshot_lease(self)
	}

	fn leases(&self) -> Arc<VersionLeases> {
		MultiTransactionInner::leases(self)
	}

	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<Vec<Option<Committed>>, ValueError> {
		MultiTransactionInner::get(self, ctx, keys, version)
	}
}

pub trait MultiStorage {
	fn store(&self) -> &MultiStore;

	fn wal(&self) -> &CommitWalImpl;
}

impl MultiStorage for MultiTransaction {
	fn store(&self) -> &MultiStore {
		multi_inner_of(self).store()
	}

	fn wal(&self) -> &CommitWalImpl {
		multi_inner_of(self).wal()
	}
}

fn multi_inner_of(multi: &MultiTransaction) -> &MultiTransactionInner {
	let api: &dyn Any = &**multi;
	api.downcast_ref::<MultiTransactionInner>()
		.expect("the multi transaction handle wraps the multi transaction of this crate")
}

impl MultiReadApi for MultiReadTransactionImpl {
	fn id(&self) -> TransactionId {
		self.tm.id()
	}

	fn version(&self) -> CommitVersion {
		MultiReadTransactionImpl::version(self)
	}

	fn commit_progress(&self) -> Result<CommitProgress, ValueError> {
		self.engine.commit_progress()
	}

	fn read_as_of_version_exclusive(&mut self, version: CommitVersion) {
		MultiReadTransactionImpl::read_as_of_version_exclusive(self, version)
	}

	fn attach_counters(&mut self, counters: Counters) {
		MultiReadTransactionImpl::attach_counters(self, counters)
	}

	fn detach_counters(&mut self) {
		MultiReadTransactionImpl::detach_counters(self)
	}

	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
	) -> Result<Vec<Option<TransactionValue>>, ValueError> {
		MultiReadTransactionImpl::get(self, ctx, keys)
	}

	fn contains(&self, ctx: &TransactionContext, keys: &[TaggedKey]) -> Result<Vec<bool>, ValueError> {
		MultiReadTransactionImpl::contains(self, ctx, keys)
	}

	fn scan(&self, ctx: &Arc<TransactionContext>) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
		MultiReadTransactionImpl::scan(self, ctx)
	}

	fn range(
		&self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey> {
		MultiReadTransactionImpl::range(self, ctx, range, scope, batch_size)
	}

	fn range_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StorageRowKey> {
		MultiReadTransactionImpl::range_row(self, ctx, storage, start, end, scope, batch_size)
	}

	fn range_partitioned_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, StoragePartitionedRowKey> {
		MultiReadTransactionImpl::range_partitioned_row(self, ctx, storage, start, end, scope, batch_size)
	}

	fn newest_partitioned_rows(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		partitions: &[Partition],
		scope: RangeScope,
	) -> Result<Vec<Option<MultiVersionRow<StoragePartitionedRowKey>>>, ValueError> {
		MultiReadTransactionImpl::newest_partitioned_rows(self, ctx, storage, partitions, scope)
	}

	fn range_rev(
		&self,
		ctx: &Arc<TransactionContext>,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		batch_size: usize,
	) -> MultiRange<'_, TaggedKey> {
		MultiReadTransactionImpl::range_rev(self, ctx, range, scope, batch_size)
	}

	fn clone_box(&self) -> Box<dyn MultiReadApi> {
		Box::new(self.clone())
	}
}
