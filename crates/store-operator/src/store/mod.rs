// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod buffered_disk;
mod collectors;
pub(crate) mod layers;
pub mod memory_only;
pub mod merge;
pub mod pin;
pub mod state;

use std::sync::Arc;

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::interface::{
	operator::FlowCheckpoint,
	store::{RowLimit, WalkStep},
};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::flow::{FlowId, OperatorId},
	key::{
		bound::TaggedKeyBoundRange,
		operator::state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	},
	metrics::{collect::MetricsCollector, page_cache::PageCacheMetrics},
};
use reifydb_runtime::shutdown::Shutdown;
use reifydb_value::error::ValueError;
use reifydb_wal::lsn::Lsn;

use crate::{
	actor::flush::PendingFlush,
	api::{Checkpoints, Flush, Metrics, StateRead, StateWrite},
	config::{BufferedDiskConfig, BufferedDiskWiring, MemoryOnlyConfig},
	error::StoreOperatorError,
	flush::{OperatorBufferMetrics, OperatorCommitGuard},
	operator_queue::{OperatorQueueStore, map::OperatorQueue},
	store::{
		buffered_disk::BufferedDiskOperatorStore, layers::StateLayers, memory_only::MemoryOnlyOperatorStore,
		merge::Merge, pin::CheckpointPin,
	},
	types::{OperatorBatch, OperatorWrite},
};

#[repr(u8)]
#[derive(Clone)]
pub enum OperatorStore {
	BufferedDisk(BufferedDiskOperatorStore) = 0,
	MemoryOnly(MemoryOnlyOperatorStore) = 1,
}

impl OperatorStore {
	pub fn buffered_disk(config: BufferedDiskConfig, wiring: BufferedDiskWiring) -> Self {
		OperatorStore::BufferedDisk(BufferedDiskOperatorStore::new(config, wiring))
	}

	pub fn memory_only(config: MemoryOnlyConfig) -> Self {
		OperatorStore::MemoryOnly(MemoryOnlyOperatorStore::new(config))
	}

	#[cfg(feature = "testing")]
	pub fn flush_once(&self) {
		match self {
			OperatorStore::BufferedDisk(store) => store.flush_once(),
			OperatorStore::MemoryOnly(_) => {}
		}
	}

	pub(crate) fn layers(&self) -> StateLayers<'_> {
		match self {
			OperatorStore::BufferedDisk(store) => store.layers(),
			OperatorStore::MemoryOnly(store) => store.layers(),
		}
	}

	pub(crate) fn operator_queues(&self) -> &OperatorQueueStore {
		match self {
			OperatorStore::BufferedDisk(store) => store.flush.operator_queues(),
			OperatorStore::MemoryOnly(store) => &store.operator_queues,
		}
	}
}

impl Shutdown for OperatorStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			OperatorStore::BufferedDisk(store) => store.shutdown(),
			OperatorStore::MemoryOnly(store) => store.shutdown(),
		}
	}
}

impl StateRead for OperatorStore {
	fn state_get(
		&self,
		operator: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::state_get(store, operator, keys),
			OperatorStore::MemoryOnly(store) => StateRead::state_get(store, operator, keys),
		}
	}

	fn state_exists(&self, probes: &[(OperatorId, GroupStateKey)]) -> Result<Vec<bool>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::state_exists(store, probes),
			OperatorStore::MemoryOnly(store) => StateRead::state_exists(store, probes),
		}
	}

	fn pages(&self, range: TaggedKeyBoundRange, rows: RowLimit) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::pages(store, range, rows),
			OperatorStore::MemoryOnly(store) => StateRead::pages(store, range, rows),
		}
	}

	fn walk(&self, range: TaggedKeyBoundRange, step: WalkStep) -> Merge {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::walk(store, range, step),
			OperatorStore::MemoryOnly(store) => StateRead::walk(store, range, step),
		}
	}

	fn state_last_iter(&self, range: TaggedKeyBoundRange) -> Merge {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::state_last_iter(store, range),
			OperatorStore::MemoryOnly(store) => StateRead::state_last_iter(store, range),
		}
	}

	fn group_pages(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		rows: RowLimit,
		keyspaces: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => {
				StateRead::group_pages(store, operator, groups, rows, keyspaces)
			}
			OperatorStore::MemoryOnly(store) => {
				StateRead::group_pages(store, operator, groups, rows, keyspaces)
			}
		}
	}

	fn stored_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::stored_operators(store),
			OperatorStore::MemoryOnly(store) => StateRead::stored_operators(store),
		}
	}

	fn operator_queue_snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue {
		match self {
			OperatorStore::BufferedDisk(store) => {
				StateRead::operator_queue_snapshot(store, operator, queue)
			}
			OperatorStore::MemoryOnly(store) => StateRead::operator_queue_snapshot(store, operator, queue),
		}
	}

	fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::operator_queue_has_wheel(store, operator),
			OperatorStore::MemoryOnly(store) => StateRead::operator_queue_has_wheel(store, operator),
		}
	}

	fn forgets_groups(&self) -> bool {
		match self {
			OperatorStore::BufferedDisk(store) => StateRead::forgets_groups(store),
			OperatorStore::MemoryOnly(store) => StateRead::forgets_groups(store),
		}
	}
}

impl StateWrite for OperatorStore {
	fn begin_commit(&self) -> OperatorCommitGuard {
		match self {
			OperatorStore::BufferedDisk(store) => StateWrite::begin_commit(store),
			OperatorStore::MemoryOnly(store) => StateWrite::begin_commit(store),
		}
	}

	fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		forgets: &[(OperatorId, GroupId)],
		lsn: Option<Lsn>,
	) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => StateWrite::apply_batch_with_checkpoints(
				store,
				writes,
				checkpoints,
				checkpoint_deletes,
				forgets,
				lsn,
			),
			OperatorStore::MemoryOnly(store) => StateWrite::apply_batch_with_checkpoints(
				store,
				writes,
				checkpoints,
				checkpoint_deletes,
				forgets,
				lsn,
			),
		}
	}

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => StateWrite::drop_operator(store, operator),
			OperatorStore::MemoryOnly(store) => StateWrite::drop_operator(store, operator),
		}
	}
}

impl Checkpoints for OperatorStore {
	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::checkpoint_set(store, flow, checkpoint),
			OperatorStore::MemoryOnly(store) => Checkpoints::checkpoint_set(store, flow, checkpoint),
		}
	}

	fn check_checkpoints(&self, checkpoints: &[(FlowId, FlowCheckpoint)]) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::check_checkpoints(store, checkpoints),
			OperatorStore::MemoryOnly(store) => Checkpoints::check_checkpoints(store, checkpoints),
		}
	}

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::checkpoint_remove(store, flow),
			OperatorStore::MemoryOnly(store) => Checkpoints::checkpoint_remove(store, flow),
		}
	}

	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::checkpoint_get(store, flow),
			OperatorStore::MemoryOnly(store) => Checkpoints::checkpoint_get(store, flow),
		}
	}

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::lowest_checkpoint(store),
			OperatorStore::MemoryOnly(store) => Checkpoints::lowest_checkpoint(store),
		}
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::lowest_checkpoint_lsn(store),
			OperatorStore::MemoryOnly(store) => Checkpoints::lowest_checkpoint_lsn(store),
		}
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::checkpoint_list(store),
			OperatorStore::MemoryOnly(store) => Checkpoints::checkpoint_list(store),
		}
	}

	fn checkpoint_pin(&self, version: CommitVersion) -> CheckpointPin {
		match self {
			OperatorStore::BufferedDisk(store) => Checkpoints::checkpoint_pin(store, version),
			OperatorStore::MemoryOnly(store) => Checkpoints::checkpoint_pin(store, version),
		}
	}
}

impl Flush for OperatorStore {
	fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			OperatorStore::BufferedDisk(store) => Flush::saved_lsn(store),
			OperatorStore::MemoryOnly(store) => Flush::saved_lsn(store),
		}
	}

	fn flush_all(&self) {
		match self {
			OperatorStore::BufferedDisk(store) => Flush::flush_all(store),
			OperatorStore::MemoryOnly(store) => Flush::flush_all(store),
		}
	}

	fn begin_flush_pending(&self) -> PendingFlush {
		match self {
			OperatorStore::BufferedDisk(store) => Flush::begin_flush_pending(store),
			OperatorStore::MemoryOnly(store) => Flush::begin_flush_pending(store),
		}
	}
}

impl Metrics for OperatorStore {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			OperatorStore::BufferedDisk(store) => Metrics::metrics_collectors(store),
			OperatorStore::MemoryOnly(store) => Metrics::metrics_collectors(store),
		}
	}

	fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		match self {
			OperatorStore::BufferedDisk(store) => Metrics::persistent_page_cache_metrics(store),
			OperatorStore::MemoryOnly(store) => Metrics::persistent_page_cache_metrics(store),
		}
	}

	fn buffer_metrics(&self) -> OperatorBufferMetrics {
		match self {
			OperatorStore::BufferedDisk(store) => Metrics::buffer_metrics(store),
			OperatorStore::MemoryOnly(store) => Metrics::buffer_metrics(store),
		}
	}
}

#[cfg(test)]
pub(crate) mod tests;
