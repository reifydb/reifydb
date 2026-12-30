// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Deref, sync::Arc};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::pod::EncodedPodRow,
};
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
use reifydb_runtime::{shutdown::Shutdown, sync::mutex::Mutex};
use reifydb_store_api::operator::{
	api::{Checkpoints, Flush, Metrics, StateRead, StateWrite},
	error::StoreOperatorError,
	flush::{OperatorBufferMetrics, OperatorCommitGuard},
	operator_queue::map::OperatorQueue,
	store::{
		merge::{Merge, MergePage, MergeSource},
		pin::{CheckpointPin, CheckpointPins},
	},
	types::{OperatorBatch, OperatorWrite, Scan},
};
use reifydb_value::{error::ValueError, reifydb_assertions};

use crate::{
	buffer::{Removal, WriteBuffer},
	config::MemoryOnlyConfig,
	operator_queue::OperatorQueueStore,
	store::{
		OperatorStoreImpl, collectors,
		layers::StateLayers,
		state::write::{apply_operator_queue_writes, split_operator_queue_writes},
	},
};
#[cfg(reifydb_assertions)]
use crate::{store::merge::merge_page, store::state::verify_group_scope};

#[derive(Clone)]
pub struct MemoryOnlyOperatorStore(Arc<MemoryOnlyInner>);

pub struct MemoryOnlyInner {
	pub(crate) buffer: WriteBuffer,
	pub(crate) operator_queues: OperatorQueueStore,
	pub(crate) checkpoints: Mutex<BTreeMap<FlowId, FlowCheckpoint>>,
	pub(crate) pins: CheckpointPins,
}

impl Deref for MemoryOnlyOperatorStore {
	type Target = MemoryOnlyInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl MemoryOnlyOperatorStore {
	pub fn new(_config: MemoryOnlyConfig) -> Self {
		Self(Arc::new(MemoryOnlyInner {
			buffer: WriteBuffer::default(),
			operator_queues: OperatorQueueStore::default(),
			checkpoints: Mutex::new(BTreeMap::new()),
			pins: CheckpointPins::new(),
		}))
	}
}

impl MemoryOnlyInner {
	pub(crate) fn layers(&self) -> StateLayers<'_> {
		StateLayers {
			buffer: &self.buffer,
			queues: &self.operator_queues,
			disk: None,
		}
	}
}

impl MergeSource for MemoryOnlyInner {
	fn merge_page(
		&self,
		operator: OperatorId,
		ranges: &[EncodedKeyRange],
		after: Option<&EncodedKey>,
		size: usize,
		scan: Scan,
	) -> Result<MergePage, StoreOperatorError> {
		merge_page(self.layers(), operator, ranges, after, size, scan)
	}
}

impl StateRead for MemoryOnlyOperatorStore {
	fn state_get(
		&self,
		operator: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		self.layers().state_get(operator, keys)
	}

	fn state_exists(&self, probes: &[(OperatorId, GroupStateKey)]) -> Result<Vec<bool>, StoreOperatorError> {
		self.layers().state_exists(probes)
	}

	fn pages(&self, range: TaggedKeyBoundRange, rows: RowLimit) -> Result<OperatorBatch, StoreOperatorError> {
		Merge::page(self.0.clone(), range, rows)
	}

	fn walk(&self, range: TaggedKeyBoundRange, step: WalkStep) -> Merge {
		Merge::walk(self.0.clone(), range, step)
	}

	fn state_last_iter(&self, range: TaggedKeyBoundRange) -> Merge {
		Merge::last(self.0.clone(), range)
	}

	fn group_pages(
		&self,
		operator: OperatorId,
		groups: &[GroupId],
		rows: RowLimit,
		keyspaces: KeyspaceMask,
	) -> Result<OperatorBatch, StoreOperatorError> {
		Merge::group_page(self.0.clone(), operator, groups, rows, keyspaces)
	}

	fn stored_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		self.layers().stored_operators()
	}

	fn operator_queue_snapshot(&self, operator: OperatorId, queue: KeyspaceId) -> OperatorQueue {
		self.operator_queues.snapshot(operator, queue)
	}

	fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool {
		self.operator_queues.has_wheel(operator)
	}

	fn forgets_groups(&self) -> bool {
		false
	}
}

impl StateWrite for MemoryOnlyOperatorStore {
	fn begin_commit(&self) -> OperatorCommitGuard {
		OperatorCommitGuard::untracked()
	}

	fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		_forgets: &[(OperatorId, GroupId)],
		_lsn: Option<Lsn>,
	) -> Result<(), StoreOperatorError> {
		reifydb_assertions! {
			self.layers().verify_classification(writes);
			verify_group_scope(writes);
		}
		let (state, queued) = split_operator_queue_writes(writes);
		let mut current = self.checkpoints.lock();
		self.buffer.record(&state, Removal::Erase);
		for (flow, checkpoint) in checkpoints {
			current.insert(*flow, *checkpoint);
		}
		for flow in checkpoint_deletes {
			current.remove(flow);
		}
		apply_operator_queue_writes(&self.operator_queues, &queued);
		Ok(())
	}

	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.operator_queues.drop_operator(operator);
		self.buffer.drop_operator(operator);
		Ok(())
	}
}

impl Checkpoints for MemoryOnlyOperatorStore {
	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		let mut current = self.checkpoints.lock();
		if current.get(&flow).is_some_and(|existing| checkpoint.version < existing.version) {
			return Err(StoreOperatorError::CheckpointOutOfRange {
				flow,
			});
		}
		current.insert(flow, checkpoint);
		Ok(())
	}

	fn check_checkpoints(&self, checkpoints: &[(FlowId, FlowCheckpoint)]) -> Result<(), StoreOperatorError> {
		let current = self.checkpoints.lock();
		for (flow, checkpoint) in checkpoints {
			if current.get(flow).is_some_and(|existing| checkpoint.version < existing.version) {
				return Err(StoreOperatorError::CheckpointOutOfRange {
					flow: *flow,
				});
			}
		}
		Ok(())
	}

	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		self.checkpoints.lock().remove(&flow);
		Ok(())
	}

	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		Ok(self.checkpoints.lock().get(&flow).copied())
	}

	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		let pinned = self.pins.floor();
		let current = self.checkpoints.lock().values().map(|checkpoint| checkpoint.version).min();
		Ok([pinned, current].into_iter().flatten().min())
	}

	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		Ok(self.checkpoints.lock().values().map(|checkpoint| checkpoint.lsn).min())
	}

	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		Ok(self.checkpoints.lock().keys().copied().collect())
	}

	fn checkpoint_pin(&self, version: CommitVersion) -> CheckpointPin {
		self.pins.pin(version)
	}
}

impl Flush for MemoryOnlyOperatorStore {
	fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		Ok(None)
	}

	fn flush_all(&self) {}
}

impl Metrics for MemoryOnlyOperatorStore {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		collectors::of(OperatorStoreImpl::MemoryOnly(self.clone()))
	}

	fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		None
	}

	fn buffer_metrics(&self) -> OperatorBufferMetrics {
		OperatorBufferMetrics {
			backlog: self.buffer.bytes(),
			..OperatorBufferMetrics::default()
		}
	}
}

impl Shutdown for MemoryOnlyOperatorStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		Ok(())
	}
}
