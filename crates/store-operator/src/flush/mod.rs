// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod checkpoint;
mod commit;
mod drop;
mod pass;
mod probe;
mod taken;

use std::{
	collections::{BTreeMap, BTreeSet},
	sync::{
		Arc,
		atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
	},
};

use reifydb_core::interface::{operator::FlowCheckpoint, store::WalFloorCheckpoint};
use reifydb_model::{
	interface::catalog::flow::{FlowId, OperatorId},
	key::operator::state::group::GroupId,
};
use reifydb_runtime::sync::{mutex::Mutex, rwlock::RwLock};
use reifydb_value::byte_size::ByteSize;
use reifydb_wal::lsn::Lsn;

#[cfg(any(test, feature = "testing"))]
use crate::hooks::FlushHooks;
use crate::{
	actor::{Waker, flush::FlushMessage},
	cache::PointCache,
	config::{BufferLimits, BufferedDiskConfig, BufferedDiskWiring},
	filter::KeyFilters,
	operator_queue::OperatorQueueStore,
	persistent::PersistentTier,
	store::buffered_disk::BufferedDiskOperatorStore,
	types::DropMarker,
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
		let operator_queues = OperatorQueueStore::with_probe(wiring.hooks.clone());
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
			point_cache: PointCache::new(
				config.point_cache,
				config.point_cache_admit_reads,
				wiring.spawner.clock().clone(),
			),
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

	fn publish_drops(&self, global: &FlushGlobals) {
		let outstanding = !global.drops.is_empty() || !global.in_flight_drops.is_empty();
		self.drops_outstanding.store(outstanding, Ordering::Release);
	}
}

#[cfg(test)]
mod tests;
