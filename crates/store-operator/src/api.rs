// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
		store::{RowLimit, WalkStep},
	},
	key::{
		bound::TaggedKeyBoundRange,
		operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	},
	metrics::collect::MetricsCollector,
};
use reifydb_store::metrics::PageCacheMetrics;
use reifydb_wal::lsn::Lsn;

use crate::{
	actor::flush::PendingFlush,
	error::StoreOperatorError,
	flush::{OperatorBufferMetrics, OperatorCommitGuard},
	operator_queue::map::OperatorQueue,
	store::{pin::CheckpointPin, state::StateLastIter, walk::Walk},
	types::{OperatorBatch, OperatorWrite},
};

pub trait StateRead {
	fn state_get(
		&self,
		operator: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError>;

	fn state_exists(&self, probes: &[(OperatorId, GroupStateKey)]) -> Result<Vec<bool>, StoreOperatorError>;

	fn pages(&self, range: TaggedKeyBoundRange, rows: RowLimit) -> Result<OperatorBatch, StoreOperatorError>;

	fn walk(&self, range: TaggedKeyBoundRange, step: WalkStep) -> Walk;

	fn state_last_iter(&self, range: TaggedKeyBoundRange) -> StateLastIter<'_>;

	fn group_pages(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		rows: RowLimit,
		keyspaces: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError>;

	fn stored_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError>;

	fn operator_queue_snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue;

	fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool;

	fn forgets_groups(&self) -> bool;
}

pub trait StateWrite {
	fn begin_commit(&self) -> OperatorCommitGuard;

	fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		forgets: &[(OperatorId, GroupId)],
		lsn: Option<Lsn>,
	) -> Result<(), StoreOperatorError>;

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError>;
}

pub trait Checkpoints {
	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError>;

	fn check_checkpoints(&self, checkpoints: &[(FlowId, FlowCheckpoint)]) -> Result<(), StoreOperatorError>;

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError>;

	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError>;

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError>;

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError>;

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError>;

	fn checkpoint_pin(&self, version: CommitVersion) -> CheckpointPin;
}

pub trait Flush {
	fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError>;

	fn flush_all(&self);

	fn begin_flush_pending(&self) -> PendingFlush;
}

pub trait Metrics {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>>;

	fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics>;

	fn buffer_metrics(&self) -> OperatorBufferMetrics;
}
