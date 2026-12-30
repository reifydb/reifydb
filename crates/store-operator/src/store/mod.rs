// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod buffered_disk;
mod collectors;
pub(crate) mod layers;
pub mod memory_only;
pub mod merge;
pub mod state;

use std::{any::Any, sync::Arc};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	interface::{
		operator::FlowCheckpoint,
		store::{RowLimit, WalkStep},
	},
	wal::lsn::Lsn,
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
use reifydb_store_api::operator::{
	api::{Checkpoints, Flush, Metrics, StateRead, StateWrite},
	error::StoreOperatorError,
	flush::{OperatorBufferMetrics, OperatorCommitGuard},
	operator_queue::map::OperatorQueue,
	store::{OperatorStore, merge::Merge, pin::CheckpointPin},
	types::{OperatorBatch, OperatorWrite},
};
use reifydb_value::error::ValueError;

use crate::{
	config::{BufferedDiskConfig, BufferedDiskWiring, MemoryOnlyConfig},
	operator_queue::OperatorQueueStore,
	store::{buffered_disk::BufferedDiskOperatorStore, memory_only::MemoryOnlyOperatorStore},
};

#[repr(u8)]
#[derive(Clone)]
pub enum OperatorStoreImpl {
	BufferedDisk(BufferedDiskOperatorStore) = 0,
	MemoryOnly(MemoryOnlyOperatorStore) = 1,
}

impl OperatorStoreImpl {
	pub fn buffered_disk(config: BufferedDiskConfig, wiring: BufferedDiskWiring) -> Self {
		OperatorStoreImpl::BufferedDisk(BufferedDiskOperatorStore::new(config, wiring))
	}

	pub fn memory_only(config: MemoryOnlyConfig) -> Self {
		OperatorStoreImpl::MemoryOnly(MemoryOnlyOperatorStore::new(config))
	}

	#[cfg(feature = "testing")]
	pub fn flush_once(&self) {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => store.flush_once(),
			OperatorStoreImpl::MemoryOnly(_) => {}
		}
	}

	pub(crate) fn operator_queues(&self) -> &OperatorQueueStore {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => store.flush.operator_queues(),
			OperatorStoreImpl::MemoryOnly(store) => &store.operator_queues,
		}
	}
}

pub fn buffered_disk_operator_store(config: BufferedDiskConfig, wiring: BufferedDiskWiring) -> OperatorStore {
	OperatorStore::new(Arc::new(OperatorStoreImpl::buffered_disk(config, wiring)))
}

pub fn memory_only_operator_store(config: MemoryOnlyConfig) -> OperatorStore {
	OperatorStore::new(Arc::new(OperatorStoreImpl::memory_only(config)))
}

pub fn operator_impl_of(store: &OperatorStore) -> &OperatorStoreImpl {
	let api: &dyn Any = &**store;
	api.downcast_ref::<OperatorStoreImpl>().expect("the operator store handle wraps another implementation")
}

impl Shutdown for OperatorStoreImpl {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => store.shutdown(),
			OperatorStoreImpl::MemoryOnly(store) => store.shutdown(),
		}
	}
}

impl StateRead for OperatorStoreImpl {
	fn state_get(
		&self,
		operator: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::state_get(store, operator, keys),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::state_get(store, operator, keys),
		}
	}

	fn state_exists(&self, probes: &[(OperatorId, GroupStateKey)]) -> Result<Vec<bool>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::state_exists(store, probes),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::state_exists(store, probes),
		}
	}

	fn pages(&self, range: TaggedKeyBoundRange, rows: RowLimit) -> Result<OperatorBatch, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::pages(store, range, rows),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::pages(store, range, rows),
		}
	}

	fn walk(&self, range: TaggedKeyBoundRange, step: WalkStep) -> Merge {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::walk(store, range, step),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::walk(store, range, step),
		}
	}

	fn state_last_iter(&self, range: TaggedKeyBoundRange) -> Merge {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::state_last_iter(store, range),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::state_last_iter(store, range),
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
			OperatorStoreImpl::BufferedDisk(store) => {
				StateRead::group_pages(store, operator, groups, rows, keyspaces)
			}
			OperatorStoreImpl::MemoryOnly(store) => {
				StateRead::group_pages(store, operator, groups, rows, keyspaces)
			}
		}
	}

	fn stored_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::stored_operators(store),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::stored_operators(store),
		}
	}

	fn operator_queue_snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => {
				StateRead::operator_queue_snapshot(store, operator, queue)
			}
			OperatorStoreImpl::MemoryOnly(store) => {
				StateRead::operator_queue_snapshot(store, operator, queue)
			}
		}
	}

	fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::operator_queue_has_wheel(store, operator),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::operator_queue_has_wheel(store, operator),
		}
	}

	fn forgets_groups(&self) -> bool {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateRead::forgets_groups(store),
			OperatorStoreImpl::MemoryOnly(store) => StateRead::forgets_groups(store),
		}
	}
}

impl StateWrite for OperatorStoreImpl {
	fn begin_commit(&self) -> OperatorCommitGuard {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => StateWrite::begin_commit(store),
			OperatorStoreImpl::MemoryOnly(store) => StateWrite::begin_commit(store),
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
			OperatorStoreImpl::BufferedDisk(store) => StateWrite::apply_batch_with_checkpoints(
				store,
				writes,
				checkpoints,
				checkpoint_deletes,
				forgets,
				lsn,
			),
			OperatorStoreImpl::MemoryOnly(store) => StateWrite::apply_batch_with_checkpoints(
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
			OperatorStoreImpl::BufferedDisk(store) => StateWrite::drop_operator(store, operator),
			OperatorStoreImpl::MemoryOnly(store) => StateWrite::drop_operator(store, operator),
		}
	}
}

impl Checkpoints for OperatorStoreImpl {
	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::checkpoint_set(store, flow, checkpoint),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::checkpoint_set(store, flow, checkpoint),
		}
	}

	fn check_checkpoints(&self, checkpoints: &[(FlowId, FlowCheckpoint)]) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::check_checkpoints(store, checkpoints),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::check_checkpoints(store, checkpoints),
		}
	}

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::checkpoint_remove(store, flow),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::checkpoint_remove(store, flow),
		}
	}

	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::checkpoint_get(store, flow),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::checkpoint_get(store, flow),
		}
	}

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::lowest_checkpoint(store),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::lowest_checkpoint(store),
		}
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::lowest_checkpoint_lsn(store),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::lowest_checkpoint_lsn(store),
		}
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::checkpoint_list(store),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::checkpoint_list(store),
		}
	}

	fn checkpoint_pin(&self, version: CommitVersion) -> CheckpointPin {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Checkpoints::checkpoint_pin(store, version),
			OperatorStoreImpl::MemoryOnly(store) => Checkpoints::checkpoint_pin(store, version),
		}
	}
}

impl Flush for OperatorStoreImpl {
	fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Flush::saved_lsn(store),
			OperatorStoreImpl::MemoryOnly(store) => Flush::saved_lsn(store),
		}
	}

	fn flush_all(&self) {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Flush::flush_all(store),
			OperatorStoreImpl::MemoryOnly(store) => Flush::flush_all(store),
		}
	}
}

impl Metrics for OperatorStoreImpl {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Metrics::metrics_collectors(store),
			OperatorStoreImpl::MemoryOnly(store) => Metrics::metrics_collectors(store),
		}
	}

	fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Metrics::persistent_page_cache_metrics(store),
			OperatorStoreImpl::MemoryOnly(store) => Metrics::persistent_page_cache_metrics(store),
		}
	}

	fn buffer_metrics(&self) -> OperatorBufferMetrics {
		match self {
			OperatorStoreImpl::BufferedDisk(store) => Metrics::buffer_metrics(store),
			OperatorStoreImpl::MemoryOnly(store) => Metrics::buffer_metrics(store),
		}
	}
}

#[cfg(test)]
pub(crate) mod tests;
