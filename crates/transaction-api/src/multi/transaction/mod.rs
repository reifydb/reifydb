// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::Any, ops::Deref, sync::Arc};

use reifydb_core::{
	event::EventBus,
	interface::{WithEventBus, store::WalCheckpoint},
	util::ioc::IocContainer,
};
use reifydb_model::{
	common::{CommitVersion, progress::CommitProgress},
	interface::catalog::config::GetConfig,
	key::any::TaggedKey,
};
use reifydb_runtime::{
	actor::system::ActorSpawner,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
};
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::{
	TransactionId,
	commit::DeferredFlowCommit,
	interceptor::{chain::InterceptorChain, transaction::PostCommitInterceptor},
	multi::{
		lease::{VersionLeaseGuard, VersionLeases},
		transaction::{read::MultiReadTransaction, write::MultiWriteTransaction},
		types::Committed,
	},
	wal::{CheckpointedStore, CommitWal},
};

pub mod read;
pub mod write;

pub trait MultiTransactionApi: Any + Send + Sync {
	fn event_bus(&self) -> &EventBus;

	fn current_version(&self) -> Result<CommitVersion, ValueError>;

	fn commit_progress(&self) -> Result<CommitProgress, ValueError>;

	fn sync_commit_log(&self);

	fn done_until(&self) -> CommitVersion;

	fn wait_for_mark_timeout(&self, version: CommitVersion, timeout: Duration) -> bool;

	fn notify_on_mark(&self, version: CommitVersion, callback: Box<dyn FnOnce() + Send>);

	fn oracle_window_count(&self) -> usize;

	fn spawner(&self) -> ActorSpawner;

	fn config(&self) -> Arc<dyn GetConfig>;

	fn stop_commits(&self) -> Result<CommitVersion, ValueError>;

	fn bootstrapping_completed(&self);

	fn commit_wal(&self) -> &CommitWal;

	fn store_checkpoint(&self, store: CheckpointedStore) -> Result<Arc<dyn WalCheckpoint>, ValueError>;

	fn clear_flush_floor(&self);

	fn query_done_until(&self) -> CommitVersion;

	fn runtime_context(&self) -> RuntimeContext;

	fn generate_transaction_id(&self) -> TransactionId;

	fn version(&self) -> Result<CommitVersion, ValueError>;

	fn open_query(self: Arc<Self>, id: TransactionId) -> Result<MultiReadTransaction, ValueError>;

	fn open_query_at_version(
		self: Arc<Self>,
		id: TransactionId,
		lease: &VersionLeaseGuard,
	) -> Result<MultiReadTransaction, ValueError>;

	fn open_command(self: Arc<Self>, id: TransactionId) -> Result<MultiWriteTransaction, ValueError>;

	fn open_deferred_flow_commit(
		self: Arc<Self>,
		post_commit: InterceptorChain<dyn PostCommitInterceptor + Send + Sync>,
		marker_source: Option<(IocContainer, Clock)>,
	) -> Result<DeferredFlowCommit, ValueError>;

	fn acquire_version_lease(&self, version: CommitVersion) -> Result<VersionLeaseGuard, ValueError>;

	fn acquire_cutoff_lease(&self) -> Result<VersionLeaseGuard, ValueError>;

	fn restore_lease(&self, version: CommitVersion) -> VersionLeaseGuard;

	fn acquire_current_snapshot_lease(&self) -> Result<(CommitVersion, VersionLeaseGuard), ValueError>;

	fn leases(&self) -> Arc<VersionLeases>;

	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<Vec<Option<Committed>>, ValueError>;
}

#[derive(Clone)]
pub struct MultiTransaction(Arc<dyn MultiTransactionApi>);

impl MultiTransaction {
	pub fn new(api: Arc<dyn MultiTransactionApi>) -> Self {
		Self(api)
	}

	pub fn begin_query(&self, id: TransactionId) -> Result<MultiReadTransaction, ValueError> {
		self.0.clone().open_query(id)
	}

	pub fn begin_query_at_version(
		&self,
		id: TransactionId,
		lease: &VersionLeaseGuard,
	) -> Result<MultiReadTransaction, ValueError> {
		self.0.clone().open_query_at_version(id, lease)
	}

	pub fn begin_command(&self, id: TransactionId) -> Result<MultiWriteTransaction, ValueError> {
		self.0.clone().open_command(id)
	}

	pub fn begin_deferred_flow_commit(
		&self,
		post_commit: InterceptorChain<dyn PostCommitInterceptor + Send + Sync>,
		marker_source: Option<(IocContainer, Clock)>,
	) -> Result<DeferredFlowCommit, ValueError> {
		self.0.clone().open_deferred_flow_commit(post_commit, marker_source)
	}
}

impl Deref for MultiTransaction {
	type Target = dyn MultiTransactionApi;

	fn deref(&self) -> &Self::Target {
		&*self.0
	}
}

impl WithEventBus for MultiTransaction {
	fn event_bus(&self) -> &EventBus {
		self.0.event_bus()
	}
}
