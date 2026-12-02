// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem,
	sync::{
		Arc, OnceLock,
		atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
	},
};

use dashmap::DashMap;
use reifydb_core::{interface::catalog::flow::OperatorId, util::budget::MemoryBudget};
use reifydb_filter::adaptive::AdaptiveKeyFilter;
use reifydb_runtime::sync::{mutex::Mutex, rwlock::RwLock};
use reifydb_value::byte_size::ByteSize;

use crate::{
	resident::{
		GlobalInner, OPERATOR_LOCAL_FRACTION, OperatorResidentStateMetrics, ResidentLimits, Shared, slot::Slot,
	},
	types::DropMarker,
};

impl Shared {
	pub(crate) fn new(limits: ResidentLimits) -> Self {
		Self {
			slots: DashMap::new(),
			global: Mutex::new(GlobalInner::default()),
			drops_outstanding: AtomicBool::new(false),
			drain: Mutex::new(()),
			flusher: Mutex::new(()),
			accounting: RwLock::new(()),
			sinks: OnceLock::new(),
			census: OnceLock::new(),
			budget: Arc::new(MemoryBudget::new(limits.budget)),
			entries: AtomicU64::new(0),
			tombstones: AtomicU64::new(0),
			dirty: AtomicU64::new(0),
			dirty_bytes: AtomicU64::new(0),
			entry_limit: limits.entries,
			tombstone_limit: limits.tombstones,
			dirty_budget: limits.dirty_budget,
			waker: Mutex::new(None),
			evictor: Mutex::new(None),
			metrics: Mutex::new(OperatorResidentStateMetrics::default()),
			triggered: AtomicBool::new(false),
			evict_pending: AtomicBool::new(false),
			evict_parked: AtomicBool::new(false),
			sweep_targets: Mutex::new(BTreeSet::new()),
			sweep_targets_pending: AtomicBool::new(false),
			starved_operators: Mutex::new(BTreeSet::new()),
			filter: Arc::new(AdaptiveKeyFilter::new()),
			filter_decided: AtomicBool::new(false),
			sweep_cursor: AtomicU64::new(0),
			in_flight: AtomicUsize::new(0),
			next_guard: AtomicU64::new(0),
			live_heads: Mutex::new(BTreeMap::new()),
			applied: Mutex::new(None),
			last_saved: Mutex::new(None),
			#[cfg(test)]
			persist_interlock: Mutex::new(None),
			#[cfg(test)]
			stage_interlock: Mutex::new(None),
		}
	}

	pub(crate) fn charge_entries(&self, count: usize) {
		self.entries.fetch_add(count as u64, Ordering::Relaxed);
	}

	pub(crate) fn release_entries(&self, count: usize) {
		let amount = count as u64;
		let mut current = self.entries.load(Ordering::Relaxed);
		loop {
			let next = current.saturating_sub(amount);
			match self.entries.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
				Ok(_) => return,
				Err(observed) => current = observed,
			}
		}
	}

	pub(crate) fn charge_tombstones(&self, count: usize) {
		self.tombstones.fetch_add(count as u64, Ordering::Relaxed);
	}

	pub(crate) fn release_tombstones(&self, count: usize) {
		let amount = count as u64;
		let mut current = self.tombstones.load(Ordering::Relaxed);
		loop {
			let next = current.saturating_sub(amount);
			match self.tombstones.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
			{
				Ok(_) => return,
				Err(observed) => current = observed,
			}
		}
	}

	pub(crate) fn over_tombstone_limit(&self) -> bool {
		self.tombstones.load(Ordering::Relaxed) > self.tombstone_limit
	}

	pub(crate) fn charge_dirty(&self, count: usize) {
		self.dirty.fetch_add(count as u64, Ordering::Relaxed);
	}

	pub(crate) fn release_dirty(&self, count: usize) {
		let amount = count as u64;
		let mut current = self.dirty.load(Ordering::Relaxed);
		loop {
			let next = current.saturating_sub(amount);
			match self.dirty.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
				Ok(_) => return,
				Err(observed) => current = observed,
			}
		}
	}

	pub(crate) fn charge_dirty_bytes(&self, amount: ByteSize) {
		self.dirty_bytes.fetch_add(amount.as_bytes(), Ordering::Relaxed);
	}

	pub(crate) fn release_dirty_bytes(&self, amount: ByteSize) {
		let amount = amount.as_bytes();
		let mut current = self.dirty_bytes.load(Ordering::Relaxed);
		loop {
			let next = current.saturating_sub(amount);
			match self.dirty_bytes.compare_exchange_weak(
				current,
				next,
				Ordering::Relaxed,
				Ordering::Relaxed,
			) {
				Ok(_) => return,
				Err(observed) => current = observed,
			}
		}
	}

	pub(crate) fn dirty_footprint(&self) -> ByteSize {
		ByteSize::from_bytes(self.dirty_bytes.load(Ordering::Relaxed))
	}

	pub(crate) fn over_dirty_budget(&self) -> bool {
		self.dirty_footprint() > self.dirty_budget || self.dirty.load(Ordering::Relaxed) > self.entry_limit
	}

	pub(crate) fn slot(&self, operator: OperatorId) -> Option<Arc<Slot>> {
		self.slots.get(&operator).map(|slot| Arc::clone(slot.value()))
	}

	pub(crate) fn slot_or_create(&self, operator: OperatorId) -> Arc<Slot> {
		if let Some(slot) = self.slot(operator) {
			return slot;
		}
		Arc::clone(self.slots.entry(operator).or_insert_with(|| Arc::new(Slot::new(operator))).value())
	}

	pub(crate) fn operators(&self) -> Vec<OperatorId> {
		let mut operators: Vec<OperatorId> = self.slots.iter().map(|slot| *slot.key()).collect();
		operators.sort_unstable();
		operators
	}

	pub(crate) fn local_caps(&self, live_operators: u64) -> (ByteSize, u64) {
		let share = live_operators.clamp(1, OPERATOR_LOCAL_FRACTION);
		(ByteSize::from_bytes(self.budget.limit().as_bytes() / share), self.tombstone_limit / share)
	}

	pub(crate) fn mark_sweep_target(&self, operator: OperatorId) {
		self.sweep_targets.lock().insert(operator);
		self.sweep_targets_pending.store(true, Ordering::Release);
	}

	pub(crate) fn take_sweep_targets(&self) -> BTreeSet<OperatorId> {
		let targets = mem::take(&mut *self.sweep_targets.lock());
		self.sweep_targets_pending.store(false, Ordering::Release);
		targets
	}

	pub(crate) fn dropped(&self, predicate: impl Fn(&DropMarker) -> bool) -> bool {
		if !self.drops_outstanding.load(Ordering::Acquire) {
			return false;
		}
		self.global.lock().any_drop(predicate)
	}

	pub(crate) fn publish_drops(&self, global: &GlobalInner) {
		let outstanding = !global.drops.is_empty() || !global.in_flight_drops.is_empty();
		self.drops_outstanding.store(outstanding, Ordering::Release);
	}
}
