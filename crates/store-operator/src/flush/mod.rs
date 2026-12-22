// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod checkpoint;
mod probe;

use std::{
	collections::{BTreeMap, BTreeSet},
	mem,
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
	},
};

use reifydb_core::{
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
		store::WalFloorCheckpoint,
	},
	key::operator::state::group::GroupId,
};
use reifydb_runtime::sync::{
	mutex::Mutex,
	rwlock::{RwLock, RwLockReadGuard, RwLockWriteGuard},
};
use reifydb_value::{byte_size::ByteSize, reifydb_assertions};
use reifydb_wal::lsn::Lsn;
use tracing::instrument;

#[cfg(any(test, feature = "testing"))]
use crate::hooks::FlushHooks;
use crate::{
	actor::{Waker, flush::FlushMessage},
	buffer::WriteBuffer,
	cache::PointCache,
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring},
	error::StoreOperatorError,
	filter::KeyFilters,
	operator_queue::{FrozenOperatorQueues, OperatorQueueStore},
	persistent::{Apply, PersistentTier},
	store::buffered_disk::BufferedDiskOperatorStore,
	types::{DropMarker, FlushBatch},
};

#[derive(Clone, Default)]
pub enum FlushProbe {
	#[default]
	Off,
	#[cfg(any(test, feature = "testing"))]
	Testing(Arc<dyn FlushHooks>),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OperatorBufferMetrics {
	pub wakes: u64,
	pub tick_wakes: u64,
	pub slices: u64,
	pub persisted: u64,
	pub released: ByteSize,
	pub backlog: ByteSize,
}

pub enum OperatorCommitGuard {
	Tracked {
		store: BufferedDiskOperatorStore,
		id: u64,
	},
	Untracked,
}

impl Drop for OperatorCommitGuard {
	fn drop(&mut self) {
		if let OperatorCommitGuard::Tracked {
			store,
			id,
		} = self
		{
			store.flush.end_commit(*id);
		}
	}
}

#[derive(Default)]
struct FlushGlobals {
	checkpoints: BTreeMap<FlowId, Option<FlowCheckpoint>>,
	in_flight_checkpoints: BTreeMap<FlowId, Option<FlowCheckpoint>>,
	first_unflushed: BTreeMap<FlowId, Lsn>,
	drops: Vec<DropMarker>,
	in_flight_drops: Vec<DropMarker>,
	forgotten: BTreeSet<(OperatorId, GroupId)>,
	flushing: bool,
}

impl FlushGlobals {
	fn any_drop(&self, operator: OperatorId) -> bool {
		self.drops.iter().chain(self.in_flight_drops.iter()).any(|marker| match marker {
			DropMarker::OperatorState(candidate) => *candidate == operator,
		})
	}
}

struct FlushSinks {
	persistent: PersistentTier,
	checkpoint: Option<Arc<dyn WalFloorCheckpoint>>,
}

struct Taken {
	batch: FlushBatch,
	operators: Vec<OperatorId>,
}

pub struct FlushCoordinator {
	global: Mutex<FlushGlobals>,
	drops_outstanding: AtomicBool,
	drain: RwLock<()>,
	flusher: Mutex<()>,
	sinks: FlushSinks,
	limits: BufferLimits,
	in_flight: AtomicUsize,
	next_guard: AtomicU64,
	live_heads: Mutex<BTreeMap<u64, Option<Lsn>>>,
	applied: Mutex<Option<Lsn>>,
	last_saved: Mutex<Option<Lsn>>,
	waker: Mutex<Option<Waker<FlushMessage>>>,
	triggered: AtomicBool,
	operator_queues: OperatorQueueStore,
	filters: KeyFilters,
	point_cache: PointCache,
	metrics: Mutex<OperatorBufferMetrics>,
	probe: FlushProbe,
	#[cfg(test)]
	pub(crate) persist_interlock: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl FlushCoordinator {
	#[cfg_attr(
		not(all(feature = "sqlite", not(target_arch = "wasm32"))),
		allow(unreachable_code, unused_variables)
	)]
	pub(crate) fn new(config: &BufferedDiskConfig, wiring: &BufferedDiskWiring) -> Self {
		let operator_queues = OperatorQueueStore::default();
		operator_queues.load(&wiring.persistent.storage);
		Self {
			global: Mutex::new(FlushGlobals::default()),
			drops_outstanding: AtomicBool::new(false),
			drain: RwLock::new(()),
			flusher: Mutex::new(()),
			sinks: FlushSinks {
				persistent: wiring.persistent.storage.clone(),
				checkpoint: wiring.persistent.checkpoint.clone(),
			},
			limits: config.buffer,
			in_flight: AtomicUsize::new(0),
			next_guard: AtomicU64::new(0),
			live_heads: Mutex::new(BTreeMap::new()),
			applied: Mutex::new(None),
			last_saved: Mutex::new(None),
			waker: Mutex::new(None),
			triggered: AtomicBool::new(false),
			operator_queues,
			filters: KeyFilters::default(),
			point_cache: PointCache::new(config.point_cache, wiring.spawner.clock().clone()),
			metrics: Mutex::new(OperatorBufferMetrics::default()),
			probe: wiring.hooks.clone(),
			#[cfg(test)]
			persist_interlock: Mutex::new(None),
		}
	}

	pub(crate) fn attach_flusher(&self, flusher: Waker<FlushMessage>) {
		*self.waker.lock() = Some(flusher);
	}

	pub(crate) fn operator_queues(&self) -> &OperatorQueueStore {
		&self.operator_queues
	}

	pub(crate) fn filters(&self) -> &KeyFilters {
		&self.filters
	}

	pub(crate) fn point_cache(&self) -> &PointCache {
		&self.point_cache
	}

	fn checkpoint(&self) -> Option<&Arc<dyn WalFloorCheckpoint>> {
		self.sinks.checkpoint.as_ref()
	}

	pub(crate) fn begin_commit(&self) -> u64 {
		self.in_flight.fetch_add(1, Ordering::SeqCst);
		let head = self.checkpoint().and_then(|checkpoint| {
			checkpoint.appended_head().unwrap_or_else(|err| {
				panic!("operator commit could not read the commit log appended head: {err}")
			})
		});
		let id = self.next_guard.fetch_add(1, Ordering::Relaxed);
		self.live_heads.lock().insert(id, head);
		id
	}

	pub(crate) fn end_commit(&self, id: u64) {
		self.live_heads.lock().remove(&id);
		self.in_flight.fetch_sub(1, Ordering::SeqCst);
	}

	pub(crate) fn apply_guard(&self) -> RwLockReadGuard<'_, ()> {
		self.drain.read()
	}

	#[instrument(name = "store::operator::flush::acquire", level = "debug", skip_all)]
	pub(crate) fn flush_guard(&self) -> RwLockWriteGuard<'_, ()> {
		self.drain.write()
	}

	pub(crate) fn record_lsn(&self, lsn: Option<Lsn>) {
		if let Some(lsn) = lsn {
			let mut applied = self.applied.lock();
			*applied = (*applied).max(Some(lsn));
		}
	}

	pub(crate) fn record_applied(
		&self,
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		forgets: &[(OperatorId, GroupId)],
	) {
		if checkpoints.is_empty() && checkpoint_deletes.is_empty() && forgets.is_empty() {
			return;
		}
		let mut global = self.global.lock();
		global.forgotten.extend(forgets.iter().copied());
		for (flow, checkpoint) in checkpoints {
			global.checkpoints.insert(*flow, Some(*checkpoint));
			global.first_unflushed.entry(*flow).or_insert(checkpoint.lsn);
		}
		for flow in checkpoint_deletes {
			global.checkpoints.insert(*flow, None);
			global.first_unflushed.remove(flow);
		}
	}

	pub(crate) fn observe_write(&self, buffer: &WriteBuffer) {
		let (bytes, entries) = buffer.dirty();
		if bytes <= self.limits.dirty_bytes && entries <= self.limits.dirty_entries {
			return;
		}
		if self.triggered.swap(true, Ordering::AcqRel) {
			return;
		}
		self.metrics.lock().wakes += 1;
		let waker = self.waker.lock().clone();
		if let Some(waker) = waker {
			waker.wake(FlushMessage::Pressure);
		}
	}

	pub(crate) fn record_drop(&self, marker: DropMarker) {
		let mut global = self.global.lock();
		global.drops.push(marker);
		self.publish_drops(&global);
	}

	fn publish_drops(&self, global: &FlushGlobals) {
		let outstanding = !global.drops.is_empty() || !global.in_flight_drops.is_empty();
		self.drops_outstanding.store(outstanding, Ordering::Release);
	}

	pub(crate) fn dropped(&self, operator: OperatorId) -> bool {
		if !self.drops_outstanding.load(Ordering::Acquire) {
			return false;
		}
		self.global.lock().any_drop(operator)
	}

	#[instrument(name = "store::operator::flush::pending", level = "trace", skip_all)]
	pub(crate) fn pending(&self, buffer: &WriteBuffer) -> bool {
		let staged = {
			let global = self.global.lock();
			!global.checkpoints.is_empty() || !global.drops.is_empty() || !global.forgotten.is_empty()
		};
		staged || buffer.dirty().1 > 0 || self.operator_queues.pending()
	}

	#[instrument(name = "store::operator::flush::all", level = "debug", skip_all)]
	pub(crate) fn flush_all(&self, buffer: &WriteBuffer) {
		let _flusher = self.flusher.lock();
		let mut flushed = false;
		while self.flush_pass(buffer) {
			flushed = true;
		}
		if !flushed {
			self.advance_idle(buffer);
		}
	}

	#[instrument(name = "store::operator::flush::once", level = "debug", skip_all)]
	pub(crate) fn flush_once(&self, buffer: &WriteBuffer) {
		let _flusher = self.flusher.lock();
		if !self.flush_pass(buffer) {
			self.advance_idle(buffer);
		}
	}

	pub(crate) fn note_tick(&self) {
		self.metrics.lock().tick_wakes += 1;
	}

	pub(crate) fn metrics(&self, buffer: &WriteBuffer) -> OperatorBufferMetrics {
		let mut metrics = *self.metrics.lock();
		metrics.backlog = buffer.bytes();
		metrics
	}

	fn flush_pass(&self, buffer: &WriteBuffer) -> bool {
		let taken = {
			let _staging = self.flush_guard();
			self.take(buffer)
		};
		let Some(taken) = taken else {
			return false;
		};
		self.probe.on_freeze();
		self.persist(&taken.batch)
			.expect("operator state flush must persist; a dropped batch loses buffered rows");
		self.filters.record_persisted(&taken.batch.writes);
		self.point_cache.record_persisted(&taken.batch);
		{
			let _staging = self.flush_guard();
			self.settle(buffer, &taken);
		}
		self.probe.on_settled();
		true
	}

	fn marker_through(&self) -> Option<Lsn> {
		let applied = *self.applied.lock();
		let lowest_live = self.live_heads.lock().values().min().copied();
		match lowest_live {
			Some(head) => applied.min(head),
			None => applied,
		}
	}

	fn advance_idle(&self, buffer: &WriteBuffer) {
		let Some(checkpoint) = self.checkpoint() else {
			return;
		};
		let head = checkpoint.durable_head().unwrap_or_else(|err| {
			panic!("operator idle flush could not read the commit log durable head: {err}")
		});
		{
			let _staging = self.flush_guard();
			if self.in_flight.load(Ordering::SeqCst) != 0
				|| self.pending(buffer) || self.global.lock().flushing
			{
				return;
			}
		}
		let Some(head) = head else {
			return;
		};
		if self.last_saved.lock().is_some_and(|last| head <= last) {
			return;
		}
		let marker = FlushBatch {
			through: Some(head),
			..FlushBatch::default()
		};
		self.persist(&marker).expect("operator idle flush must persist its saved lsn marker");
		let mut applied = self.applied.lock();
		*applied = (*applied).max(Some(head));
	}

	#[instrument(name = "store::operator::flush::take", level = "debug", skip_all)]
	fn take(&self, buffer: &WriteBuffer) -> Option<Taken> {
		let frozen = buffer.freeze();
		let operator_queues = self.operator_queues.freeze();
		let mut global = self.global.lock();
		if frozen.writes.is_empty()
			&& operator_queues.is_empty()
			&& global.checkpoints.is_empty()
			&& global.drops.is_empty()
			&& global.forgotten.is_empty()
		{
			return None;
		}
		let through = match self.checkpoint().is_some() {
			true => self.marker_through(),
			false => None,
		};
		let checkpoints = mem::take(&mut global.checkpoints);
		let drops = mem::take(&mut global.drops);
		global.in_flight_checkpoints = checkpoints.clone();
		global.in_flight_drops = drops.clone();
		self.publish_drops(&global);
		global.flushing = true;
		Some(Taken {
			batch: FlushBatch {
				writes: frozen.writes,
				checkpoints,
				drops,
				forgotten: mem::take(&mut global.forgotten).into_iter().collect(),
				operator_queues: operator_queues
					.iter()
					.flat_map(FrozenOperatorQueues::changes)
					.collect(),
				bytes: frozen.bytes,
				through,
			},
			operators: frozen.operators,
		})
	}

	#[instrument(name = "store::operator::flush::persist", level = "debug", skip_all)]
	fn persist(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError> {
		#[cfg(test)]
		{
			let interlock = self.persist_interlock.lock().take();
			if let Some(interlock) = interlock {
				interlock();
			}
		}
		let durable = match batch.through {
			Some(through) => Some(through),
			None if !batch.writes.is_empty() && self.checkpoint().is_some() => *self.applied.lock(),
			None => None,
		};
		if let Some(through) = durable {
			self.checkpoint()
				.expect(
					"a flush batch carries a saved lsn only when a commit log checkpoint is attached",
				)
				.make_durable(through)
				.unwrap_or_else(|err| {
					panic!(
						"operator flush could not make the commit log durable through lsn {}: {err}",
						through.as_u64()
					)
				});
		}
		Apply::apply(&self.sinks.persistent, batch)?;
		self.probe.on_apply(batch.through);
		if let Some(through) = batch.through {
			self.checkpoint()
				.expect(
					"a flush batch carries a saved lsn only when a commit log checkpoint is attached",
				)
				.saved_through(through)
				.unwrap_or_else(|err| {
					panic!(
						"operator flush saved through lsn {} but could not move its commit log floor: {err}",
						through.as_u64()
					)
				});
			*self.last_saved.lock() = Some(through);
			self.probe.on_saved(through);
		}
		Ok(())
	}

	#[instrument(name = "store::operator::flush::settle", level = "debug", skip_all)]
	fn settle(&self, buffer: &WriteBuffer, taken: &Taken) {
		{
			let mut global = self.global.lock();
			global.in_flight_drops.clear();
			self.publish_drops(&global);
		}
		buffer.settle(&taken.operators);
		self.probe.on_released();
		{
			let mut global = self.global.lock();
			for flow in taken.batch.checkpoints.keys() {
				global.first_unflushed.remove(flow);
			}
			global.in_flight_checkpoints.clear();
		}
		self.operator_queues.settle();
		self.triggered.store(false, Ordering::Release);
		{
			let mut metrics = self.metrics.lock();
			metrics.slices += 1;
			metrics.persisted += taken.batch.writes.len() as u64;
			metrics.released = metrics.released.saturating_add(taken.batch.bytes);
		}
		reifydb_assertions! {
			let counted = buffer.dirty();
			let walked = buffer.walked_dirty();
			assert_eq!(
				counted, walked,
				"store::operator::buffer dirty counters drifted: the counters carry {:?}, the active maps walk to {:?}",
				counted, walked
			);
		}
		self.global.lock().flushing = false;
	}
}

#[cfg(test)]
mod tests;
