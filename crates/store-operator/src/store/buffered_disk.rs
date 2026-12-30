// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	ops::Deref,
	sync::{Arc, OnceLock},
};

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
use reifydb_runtime::{actor::mailbox::ActorRef, shutdown::Shutdown};
use reifydb_store_api::operator::{
	api::{Checkpoints, Flush, Metrics, StateRead, StateWrite},
	error::StoreOperatorError,
	flush::{CommitTracker, OperatorBufferMetrics, OperatorCommitGuard},
	operator_queue::map::OperatorQueue,
	store::{
		merge::{Merge, MergePage, MergeSource},
		pin::{CheckpointPin, CheckpointPins},
	},
	types::{DropMarker, OperatorBatch, OperatorWrite, Scan},
};
use reifydb_value::{error::ValueError, reifydb_assertions};
use tracing::instrument;

#[cfg(test)]
use crate::store::tests::CheckpointSlot;
use crate::{
	actor::{
		Waker,
		filter::{KeyFilterActor, KeyFilterMessage},
		flush::{FlushActor, FlushMessage},
	},
	buffer::{Removal, WriteBuffer},
	cache::metrics::PointCacheCollector,
	config::{BufferedDiskConfig, BufferedDiskWiring},
	filter::metrics::KeyFilterCollector,
	flush::FlushCoordinator,
	persistent::{Checkpoint, Persistent, PersistentTier},
	store::{
		OperatorStoreImpl, collectors,
		layers::{Disk, StateLayers},
		state::write::{apply_operator_queue_writes, split_operator_queue_writes},
	},
};
#[cfg(reifydb_assertions)]
use crate::{store::merge::merge_page, store::state::verify_group_scope};

#[derive(Clone)]
pub struct BufferedDiskOperatorStore(Arc<BufferedDiskInner>);

pub struct BufferedDiskInner {
	pub(crate) buffer: WriteBuffer,
	pub(crate) flush: FlushCoordinator,
	pub(crate) persistent: PersistentTier,
	pub(crate) pins: CheckpointPins,
	pub(crate) flusher: OnceLock<ActorRef<FlushMessage>>,
	pub(crate) filterer: OnceLock<ActorRef<KeyFilterMessage>>,
	#[cfg(test)]
	pub(crate) checkpoint_interlock: CheckpointSlot,
	#[cfg(test)]
	pub(crate) write_interlock: CheckpointSlot,
}

impl Deref for BufferedDiskOperatorStore {
	type Target = BufferedDiskInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl BufferedDiskOperatorStore {
	#[cfg_attr(
		not(all(feature = "sqlite", not(target_arch = "wasm32"))),
		allow(unreachable_code, unused_variables)
	)]
	pub fn new(config: BufferedDiskConfig, wiring: BufferedDiskWiring) -> Self {
		let flush = FlushCoordinator::new(&config, &wiring);
		let persistent = wiring.persistent.storage.clone();
		let store = Self(Arc::new(BufferedDiskInner {
			buffer: WriteBuffer::default(),
			flush,
			persistent,
			pins: CheckpointPins::new(),
			flusher: OnceLock::new(),
			filterer: OnceLock::new(),
			#[cfg(test)]
			checkpoint_interlock: CheckpointSlot::new(),
			#[cfg(test)]
			write_interlock: CheckpointSlot::new(),
		}));
		let actor = FlushActor::spawn(&wiring.spawner, store.clone(), config.flush_interval);
		store.flush.attach_flusher(Waker::Spawned(actor.clone()));
		let _ = store.flusher.set(actor);
		let filterer = KeyFilterActor::spawn(&wiring.spawner, store.clone());
		store.flush.filters().attach(Waker::Spawned(filterer.clone()));
		let _ = store.filterer.set(filterer);
		store
	}

	pub(crate) fn flush_once(&self) {
		self.flush.flush_once(&self.buffer);
	}
}

impl BufferedDiskInner {
	pub(crate) fn layers(&self) -> StateLayers<'_> {
		StateLayers {
			buffer: &self.buffer,
			queues: self.flush.operator_queues(),
			disk: Some(Disk {
				persistent: &self.persistent,
				flush: &self.flush,
			}),
		}
	}
}

impl MergeSource for BufferedDiskInner {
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

impl CommitTracker for BufferedDiskInner {
	fn end_commit(&self, id: u64) {
		self.flush.end_commit(id);
	}
}

impl StateRead for BufferedDiskOperatorStore {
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
		self.flush.operator_queues().snapshot(operator, queue)
	}

	fn operator_queue_has_wheel(&self, operator: OperatorId) -> bool {
		self.flush.operator_queues().has_wheel(operator)
	}

	fn forgets_groups(&self) -> bool {
		self.persistent.forgets_groups()
	}
}

impl StateWrite for BufferedDiskOperatorStore {
	fn begin_commit(&self) -> OperatorCommitGuard {
		OperatorCommitGuard::tracked(self.0.clone(), self.flush.begin_commit())
	}

	#[instrument(name = "store::operator::apply_batch_with_checkpoints", level = "debug", skip(self, writes, checkpoints, checkpoint_deletes, forgets), fields(write_count = writes.len(), checkpoint_count = checkpoints.len(), forget_count = forgets.len()))]
	fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		forgets: &[(OperatorId, GroupId)],
		lsn: Option<Lsn>,
	) -> Result<(), StoreOperatorError> {
		reifydb_assertions! {
			self.layers().verify_classification(writes);
			verify_group_scope(writes);
		}
		let (state, queued) = split_operator_queue_writes(writes);
		{
			let _applying = self.flush.apply_guard();
			self.flush.record_lsn(lsn);
			self.buffer.record(&state, Removal::Tombstone);
			self.flush.record_applied(checkpoints, checkpoint_deletes, forgets);
			self.flush.observe_write(&self.buffer);
			apply_operator_queue_writes(self.flush.operator_queues(), &queued);
			#[cfg(test)]
			self.write_interlock();
		}
		Ok(())
	}

	#[instrument(name = "store::operator::drop_operator", level = "debug", skip(self), fields(operator = operator.0))]
	fn drop_operator(&self, operator: OperatorId) -> Result<(), StoreOperatorError> {
		self.flush.operator_queues().drop_operator(operator);
		let _staging = self.flush.flush_guard();
		self.flush.record_drop(DropMarker::OperatorState(operator));
		self.buffer.drop_operator(operator);
		self.flush.filters().drop_operator(operator);
		Ok(())
	}
}

impl Checkpoints for BufferedDiskOperatorStore {
	#[instrument(name = "store::operator::checkpoint_set", level = "trace", skip(self), fields(flow = flow.0))]
	fn checkpoint_set(&self, flow: FlowId, checkpoint: FlowCheckpoint) -> Result<(), StoreOperatorError> {
		if let Some(current) = self.checkpoint_get(flow)?
			&& checkpoint.version < current.version
		{
			return Err(StoreOperatorError::CheckpointOutOfRange {
				flow,
			});
		}
		self.flush.record_checkpoint_set(flow, checkpoint);
		Ok(())
	}

	#[instrument(name = "store::operator::check_checkpoints", level = "trace", skip_all, fields(checkpoint_count = checkpoints.len()))]
	fn check_checkpoints(&self, checkpoints: &[(FlowId, FlowCheckpoint)]) -> Result<(), StoreOperatorError> {
		for (flow, checkpoint) in checkpoints {
			if let Some(current) = self.checkpoint_get(*flow)?
				&& checkpoint.version < current.version
			{
				return Err(StoreOperatorError::CheckpointOutOfRange {
					flow: *flow,
				});
			}
		}
		Ok(())
	}

	#[instrument(name = "store::operator::checkpoint_remove", level = "debug", skip(self), fields(flow = flow.0))]
	fn checkpoint_remove(&self, flow: FlowId) -> Result<(), StoreOperatorError> {
		self.flush.record_checkpoint_delete(flow);
		Ok(())
	}

	#[instrument(name = "store::operator::checkpoint_get", level = "trace", skip(self), fields(flow = flow.0))]
	fn checkpoint_get(&self, flow: FlowId) -> Result<Option<FlowCheckpoint>, StoreOperatorError> {
		if let Some(entry) = self.flush.lookup_checkpoint(flow) {
			return Ok(entry);
		}
		self.persistent.checkpoint_get(flow)
	}

	#[instrument(name = "store::operator::lowest_checkpoint", level = "trace", skip(self))]
	fn lowest_checkpoint(&self) -> Result<Option<CommitVersion>, StoreOperatorError> {
		let pinned = self.pins.floor();
		let buffered = self.flush.lowest_checkpoint();
		#[cfg(test)]
		self.checkpoint_interlock();
		let durable = self.persistent.lowest_checkpoint()?;
		Ok([pinned, buffered, durable].into_iter().flatten().min())
	}

	#[instrument(name = "store::operator::lowest_checkpoint_lsn", level = "trace", skip(self))]
	fn lowest_checkpoint_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		let buffered = self.flush.lowest_checkpoint_lsn();
		#[cfg(test)]
		self.checkpoint_interlock();
		let durable = self.persistent.lowest_checkpoint_lsn()?;
		Ok([buffered, durable].into_iter().flatten().min())
	}

	#[instrument(name = "store::operator::checkpoint_list", level = "trace", skip(self))]
	fn checkpoint_list(&self) -> Result<Vec<FlowId>, StoreOperatorError> {
		let buffered = self.flush.checkpoint_entries();
		#[cfg(test)]
		self.checkpoint_interlock();
		let mut merged: BTreeSet<FlowId> = self.persistent.checkpoint_list()?.into_iter().collect();
		for (flow, entry) in buffered {
			match entry {
				Some(_) => merged.insert(flow),
				None => merged.remove(&flow),
			};
		}
		Ok(merged.into_iter().collect())
	}

	fn checkpoint_pin(&self, version: CommitVersion) -> CheckpointPin {
		self.pins.pin(version)
	}
}

impl Flush for BufferedDiskOperatorStore {
	fn saved_lsn(&self) -> Result<Option<Lsn>, StoreOperatorError> {
		self.persistent.saved_lsn()
	}

	fn flush_all(&self) {
		self.flush.flush_all(&self.buffer);
	}
}

impl Metrics for BufferedDiskOperatorStore {
	fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		let mut all = Persistent::metrics_collectors(&self.persistent);
		all.extend(collectors::of(OperatorStoreImpl::BufferedDisk(self.clone())));
		all.push(Arc::new(KeyFilterCollector(self.clone())));
		all.push(Arc::new(PointCacheCollector(self.clone())));
		all
	}

	fn persistent_page_cache_metrics(&self) -> Option<PageCacheMetrics> {
		self.persistent.page_cache_metrics()
	}

	fn buffer_metrics(&self) -> OperatorBufferMetrics {
		self.flush.metrics(&self.buffer)
	}
}

impl Shutdown for BufferedDiskOperatorStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		self.flush_all();
		self.persistent.shutdown()
	}
}
