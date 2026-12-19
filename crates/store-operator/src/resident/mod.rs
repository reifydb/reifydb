// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod metrics;

mod apply;
mod evict;
mod flush;
mod shared;

pub mod batch;
pub mod bucket;

mod checkpoint;
pub mod slot;
mod state;

use std::{
	collections::{BTreeMap, BTreeSet},
	fmt,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
	},
};

use dashmap::DashMap;
use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	default,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
		store::WalFloorCheckpoint,
	},
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
	util::{bloom::hash_item, budget::MemoryBudget},
};
use reifydb_filter::adaptive::{AdaptiveKeyFilter, FilterMetrics};
use reifydb_runtime::sync::{mutex::Mutex, rwlock::RwLock};
#[cfg(reifydb_assertions)]
use reifydb_value::reifydb_assertions;
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};
use reifydb_wal::lsn::Lsn;

#[cfg(reifydb_assertions)]
use crate::persistent::Fetch;
use crate::{
	actor::{Waker, resident_evict::EvictMessage, resident_flush::FlushMessage},
	operator_queue::{FrozenOperatorQueues, OperatorQueueStore},
	persistent::PersistentTier,
	range::{OperatorRangeTier, RangeSink},
	resident::slot::{Slot, SlotInner},
	types::{DropMarker, FlushBatch, OperatorWrite, StagedWrite},
};

const CLOCK_PASSES: usize = 2;

pub const FLUSH_BUDGET_BYTES: ByteSize = if default::TESTING {
	default::store::OPERATOR_RESIDENT_BUDGET_TESTING
} else {
	default::store::OPERATOR_RESIDENT_BUDGET
};

pub const FLUSH_ENTRY_LIMIT: u64 = if default::TESTING {
	default::store::OPERATOR_RESIDENT_ENTRIES_TESTING
} else {
	default::store::OPERATOR_RESIDENT_ENTRIES
};

pub const TOMBSTONE_LIMIT: u64 = if default::TESTING {
	default::store::OPERATOR_RESIDENT_TOMBSTONES_TESTING
} else {
	default::store::OPERATOR_RESIDENT_TOMBSTONES
};

const OPERATOR_LOCAL_FRACTION: u64 = 16;

const STARVATION_FLUSHES: u32 = 10;

const LOCAL_LOW_WATER_PERCENT: u64 = 90;

pub const DIRTY_BUDGET_BYTES: ByteSize = if default::TESTING {
	default::store::OPERATOR_DIRTY_BUDGET_TESTING
} else {
	default::store::OPERATOR_DIRTY_BUDGET
};

pub const FLUSH_INTERVAL: Duration = if default::TESTING {
	default::store::OPERATOR_RESIDENT_FLUSH_EVERY_TESTING
} else {
	default::store::OPERATOR_RESIDENT_FLUSH_EVERY
};

pub const FILTER_KEYS_MIN: u64 = if default::TESTING {
	default::store::OPERATOR_FILTER_KEYS_MIN_TESTING
} else {
	default::store::OPERATOR_FILTER_KEYS_MIN
};

const FORGET_CHUNK_GROUPS: usize = 64;

pub(crate) type FilterCheck = Box<dyn FnOnce() + Send>;

#[derive(Debug, Clone, Copy)]
pub struct ResidentLimits {
	pub budget: ByteSize,
	pub entries: u64,
	pub tombstones: u64,
	pub dirty_budget: ByteSize,
}

impl Default for ResidentLimits {
	fn default() -> Self {
		Self {
			budget: FLUSH_BUDGET_BYTES,
			entries: FLUSH_ENTRY_LIMIT,
			tombstones: TOMBSTONE_LIMIT,
			dirty_budget: DIRTY_BUDGET_BYTES,
		}
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OperatorResidentStateMetrics {
	pub wakes: u64,
	pub tick_wakes: u64,
	pub evict_wakes: u64,
	pub slices: u64,
	pub persisted: u64,
	pub reclaimed: u64,
	pub evicted: u64,
	pub released: ByteSize,
	pub backlog: ByteSize,
}

#[derive(Debug, Default)]
pub(crate) struct GlobalInner {
	checkpoints: BTreeMap<FlowId, Option<FlowCheckpoint>>,
	in_flight_checkpoints: BTreeMap<FlowId, Option<FlowCheckpoint>>,
	first_unflushed: BTreeMap<FlowId, Lsn>,
	drops: Vec<DropMarker>,
	in_flight_drops: Vec<DropMarker>,
	forgotten: BTreeSet<(OperatorId, GroupId)>,
	flushing: bool,
	in_flight_operators: Vec<OperatorId>,
}

impl GlobalInner {
	fn any_drop(&self, predicate: impl Fn(&DropMarker) -> bool) -> bool {
		self.drops.iter().any(&predicate) || self.in_flight_drops.iter().any(&predicate)
	}
}

struct FrozenSet {
	rows: Vec<(OperatorId, KeyspaceId, Box<dyn bucket::FrozenRows>)>,
	checkpoints: BTreeMap<FlowId, Option<FlowCheckpoint>>,
	drops: Vec<DropMarker>,
	forgotten: Vec<(OperatorId, GroupId)>,
	operator_queues: Vec<FrozenOperatorQueues>,
	bytes: ByteSize,
	through: Option<Lsn>,
}

struct OperatorSinks {
	persistent: PersistentTier,
	range: OperatorRangeTier,
	checkpoint: Option<Arc<dyn WalFloorCheckpoint>>,
}

pub struct OperatorCommitGuard {
	shared: Arc<Shared>,
	id: u64,
}

impl Drop for OperatorCommitGuard {
	fn drop(&mut self) {
		self.shared.live_heads.lock().remove(&self.id);
		self.shared.in_flight.fetch_sub(1, Ordering::SeqCst);
	}
}

pub struct Shared {
	slots: DashMap<OperatorId, Arc<Slot>>,
	slot_count: AtomicU64,
	global: Mutex<GlobalInner>,
	drops_outstanding: AtomicBool,
	drain: RwLock<()>,
	flusher: Mutex<()>,
	sinks: OnceLock<OperatorSinks>,
	budget: Arc<MemoryBudget>,
	tombstones: AtomicU64,
	dirty: AtomicU64,
	dirty_bytes: AtomicU64,
	entry_limit: u64,
	tombstone_limit: u64,
	dirty_budget: ByteSize,
	waker: Mutex<Option<Waker<FlushMessage>>>,
	evictor: Mutex<Option<Waker<EvictMessage>>>,
	metrics: Mutex<OperatorResidentStateMetrics>,
	triggered: AtomicBool,
	evict_pending: AtomicBool,
	evict_parked: AtomicBool,
	sweep_targets: Mutex<BTreeSet<OperatorId>>,
	sweep_targets_pending: AtomicBool,
	starved_operators: Mutex<BTreeSet<OperatorId>>,
	filter: Arc<AdaptiveKeyFilter>,
	filter_decided: AtomicBool,
	filter_check: Mutex<Option<FilterCheck>>,
	sweep_cursor: AtomicU64,
	in_flight: AtomicUsize,
	next_guard: AtomicU64,
	live_heads: Mutex<BTreeMap<u64, Option<Lsn>>>,
	applied: Mutex<Option<Lsn>>,
	last_saved: Mutex<Option<Lsn>>,
	operator_queues: OperatorQueueStore,
	#[cfg(test)]
	persist_interlock: Mutex<Option<tests::PersistInterlock>>,
	#[cfg(test)]
	stage_interlock: Mutex<Option<tests::PersistInterlock>>,
}

#[derive(Clone)]
pub struct Resident {
	shared: Arc<Shared>,
}

impl fmt::Debug for Resident {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Resident").field("budget", &self.budget()).finish()
	}
}

impl Default for Resident {
	fn default() -> Self {
		Self::with_limits(ResidentLimits::default())
	}
}

impl Resident {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn with_budget(budget: ByteSize) -> Self {
		Self::with_limits(ResidentLimits {
			budget,
			dirty_budget: budget,
			..ResidentLimits::default()
		})
	}

	pub fn note_tick(&self) {
		self.shared.metrics.lock().tick_wakes += 1;
	}

	pub fn with_limits(limits: ResidentLimits) -> Self {
		Self {
			shared: Arc::new(Shared::new(limits)),
		}
	}

	pub(crate) fn shared(&self) -> &Shared {
		&self.shared
	}

	pub fn operator_queues(&self) -> &OperatorQueueStore {
		&self.shared.operator_queues
	}

	pub fn attach_flusher(&self, flusher: Waker<FlushMessage>) {
		*self.shared.waker.lock() = Some(flusher);
	}

	pub fn attach_evictor(&self, evictor: Waker<EvictMessage>) {
		*self.shared.evictor.lock() = Some(evictor);
	}

	pub fn attach_sinks(
		&self,
		persistent: PersistentTier,
		range: OperatorRangeTier,
		checkpoint: Option<Arc<dyn WalFloorCheckpoint>>,
	) {
		let _ = self.shared.sinks.set(OperatorSinks {
			persistent,
			range,
			checkpoint,
		});
	}

	fn checkpoint(&self) -> Option<&Arc<dyn WalFloorCheckpoint>> {
		self.shared.sinks.get().and_then(|sinks| sinks.checkpoint.as_ref())
	}

	pub fn begin_commit(&self) -> OperatorCommitGuard {
		self.shared.in_flight.fetch_add(1, Ordering::SeqCst);
		let head = self.checkpoint().and_then(|checkpoint| {
			checkpoint.appended_head().unwrap_or_else(|err| {
				panic!("operator commit could not read the commit log appended head: {err}")
			})
		});
		let id = self.shared.next_guard.fetch_add(1, Ordering::Relaxed);
		self.shared.live_heads.lock().insert(id, head);
		OperatorCommitGuard {
			shared: Arc::clone(&self.shared),
			id,
		}
	}

	fn marker_through(&self) -> Option<Lsn> {
		let applied = *self.shared.applied.lock();
		let lowest_live = self.shared.live_heads.lock().values().min().copied();
		match lowest_live {
			Some(head) => applied.min(head),
			None => applied,
		}
	}

	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub(crate) fn attach_filter_check(&self, start: FilterCheck) {
		*self.shared.filter_check.lock() = Some(start);
	}

	#[cfg_attr(not(all(feature = "sqlite", not(target_arch = "wasm32"))), allow(dead_code))]
	pub(crate) fn filter(&self) -> Arc<AdaptiveKeyFilter> {
		self.shared.filter.clone()
	}

	pub fn filter_metrics(&self) -> FilterMetrics {
		self.shared.filter.metrics()
	}

	pub(crate) fn never_persisted(&self, operator: OperatorId, key: &EncodedKey) -> bool {
		let Some((group, keyspace, suffix)) = OperatorStateKey::decode_inner(key.as_slice()) else {
			return false;
		};
		!self.shared.filter.may_contain(state_hash(operator, keyspace, group, suffix))
	}

	#[cfg(reifydb_assertions)]
	fn assert_erasable(&self, inner: &SlotInner, key: &EncodedKey) {
		reifydb_assertions! {
			let operator = inner.operator;
			let durable = self
				.shared
				.sinks
				.get()
				.and_then(|sinks| {
					sinks.persistent
						.get(operator, &[GroupStateKey::bound_unchecked(key.clone())])
						.ok()
						.and_then(|mut rows| rows.pop())
						.flatten()
				})
				.is_some();
			let dropped = self.shared.dropped(|marker| match marker {
				DropMarker::OperatorState(candidate) => *candidate == operator,
			});
			assert!(
				!durable || dropped,
				"store::operator::resident collapsed a remove on operator {} over a key that is already durable",
				operator.0
			);
		}
	}
}

fn staged_hash(operator: OperatorId, key: &GroupStateKey) -> u64 {
	let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice())
		.expect("a staged operator state key decodes into group, keyspace and suffix");
	state_hash(operator, keyspace, group, suffix)
}

pub(crate) fn state_hash(operator: OperatorId, keyspace: KeyspaceId, group: GroupId, suffix: &[u8]) -> u64 {
	hash_item(&(operator.0, keyspace.0, group.as_bytes(), suffix))
}

fn write_operator(write: &OperatorWrite) -> OperatorId {
	match write {
		OperatorWrite::Insert {
			operator,
			..
		}
		| OperatorWrite::Replace {
			operator,
			..
		}
		| OperatorWrite::Remove {
			operator,
			..
		} => *operator,
	}
}

fn drop_operator(marker: &DropMarker) -> OperatorId {
	match marker {
		DropMarker::OperatorState(operator) => *operator,
	}
}

pub(crate) fn record_state(inner: &mut SlotInner, key: EncodedKey, post: Option<EncodedPodRow>) {
	inner.record_state(key, post);
}

fn clear_drop(inner: &mut SlotInner, marker: DropMarker) {
	match marker {
		DropMarker::OperatorState(_) => {
			inner.clear_state();
		}
	}
}

fn staged_write(post: Option<EncodedPodRow>) -> StagedWrite {
	match post {
		Some(row) => StagedWrite::Set(row),
		None => StagedWrite::Remove,
	}
}

fn invalidate_flushed(range: &impl RangeSink, batch: &FlushBatch) {
	for marker in &batch.drops {
		match marker {
			DropMarker::OperatorState(operator) => {
				range.invalidate_operator(*operator);
			}
		}
	}
	let mut run: Vec<&EncodedKey> = Vec::new();
	let mut run_operator: Option<OperatorId> = None;
	for (operator, key, write) in &batch.writes {
		if (!matches!(write, StagedWrite::Remove) || run_operator != Some(*operator))
			&& let Some(owner) = run_operator.take()
		{
			range.retract_run(owner, &run);
			run.clear();
		}
		match write {
			StagedWrite::Set(row) => {
				range.insert(*operator, key.as_encoded(), row.clone());
			}
			StagedWrite::Remove => {
				run_operator = Some(*operator);
				run.push(key.as_encoded());
			}
		}
	}
	if let Some(owner) = run_operator {
		range.retract_run(owner, &run);
	}
}

#[cfg(test)]
mod tests;
