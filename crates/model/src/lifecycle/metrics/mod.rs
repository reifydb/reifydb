// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use crate::lifecycle::class::{Floor, FloorTerm, LifecycleClass};

const STARVATION_WINDOW_NANOS: u64 = 5 * 60 * 1_000_000_000;

#[derive(Debug, Default)]
pub struct GcMetrics {
	pub objects_scanned: u64,
	pub versions_dropped: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StuckOnset {
	Quiet,
	FloorPinned {
		floor: Floor,
		binding: FloorTerm,
		backlog_hint: u64,
	},
	Starved {
		binding: FloorTerm,
		backlog_hint: u64,
	},
	FloorUnresolvable,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ClassSnapshot {
	pub floor_version: u64,

	pub binding: Option<FloorTerm>,

	pub work_done: u64,

	pub backlog_hint: u64,

	pub slices: u64,

	pub stuck_slices: u64,

	pub budget_exhausted_slices: u64,

	pub gated_slices: u64,

	pub abandoned_partition_cleanups: u64,
}

#[derive(Default)]
struct ClassCounters {
	floor_version: AtomicU64,
	binding: AtomicU64,
	stuck_streak: AtomicU64,
	starved_since: AtomicU64,
	work_done: AtomicU64,
	backlog_hint: AtomicU64,
	slices: AtomicU64,
	stuck_slices: AtomicU64,
	budget_exhausted_slices: AtomicU64,
	gated_slices: AtomicU64,
	abandoned_partition_cleanups: AtomicU64,
}

impl ClassCounters {
	fn record_starvation(
		&self,
		floor_key: u64,
		binding: FloorTerm,
		work_done: u64,
		backlog_hint: u64,
	) -> StuckOnset {
		if work_done > 0 || backlog_hint == 0 {
			self.stuck_streak.store(0, Ordering::Relaxed);
			return StuckOnset::Quiet;
		}

		self.stuck_slices.fetch_add(1, Ordering::Relaxed);
		if self.stuck_streak.fetch_add(1, Ordering::Relaxed) == 0 {
			self.starved_since.store(floor_key, Ordering::Relaxed);
			return StuckOnset::Quiet;
		}

		let since = self.starved_since.load(Ordering::Relaxed);
		if floor_key < since {
			self.starved_since.store(floor_key, Ordering::Relaxed);
			return StuckOnset::Quiet;
		}
		if floor_key - since < STARVATION_WINDOW_NANOS {
			return StuckOnset::Quiet;
		}

		self.starved_since.store(floor_key, Ordering::Relaxed);
		StuckOnset::Starved {
			binding,
			backlog_hint,
		}
	}

	fn record_pinning(&self, floor: Option<(Floor, FloorTerm)>, work_done: u64, backlog_hint: u64) -> StuckOnset {
		let stuck = match floor {
			Some((floor, _)) => {
				let key = floor.monotonic_key();
				let previous = self.floor_version.swap(key, Ordering::Relaxed);
				key <= previous && work_done == 0
			}
			None => true,
		};

		if !stuck {
			self.stuck_streak.store(0, Ordering::Relaxed);
			return StuckOnset::Quiet;
		}

		self.stuck_slices.fetch_add(1, Ordering::Relaxed);
		if self.stuck_streak.fetch_add(1, Ordering::Relaxed) > 0 {
			return StuckOnset::Quiet;
		}
		if backlog_hint == 0 {
			return StuckOnset::Quiet;
		}

		match floor {
			Some((floor, binding)) => StuckOnset::FloorPinned {
				floor,
				binding,
				backlog_hint,
			},
			None => StuckOnset::FloorUnresolvable,
		}
	}

	fn snapshot(&self) -> ClassSnapshot {
		ClassSnapshot {
			floor_version: self.floor_version.load(Ordering::Relaxed),
			binding: decode_binding(self.binding.load(Ordering::Relaxed)),
			work_done: self.work_done.load(Ordering::Relaxed),
			backlog_hint: self.backlog_hint.load(Ordering::Relaxed),
			slices: self.slices.load(Ordering::Relaxed),
			stuck_slices: self.stuck_slices.load(Ordering::Relaxed),
			budget_exhausted_slices: self.budget_exhausted_slices.load(Ordering::Relaxed),
			gated_slices: self.gated_slices.load(Ordering::Relaxed),
			abandoned_partition_cleanups: self.abandoned_partition_cleanups.load(Ordering::Relaxed),
		}
	}
}

#[derive(Clone, Default)]
pub struct LifecycleMetrics {
	classes: Arc<BTreeMap<LifecycleClass, ClassCounters>>,
}

impl LifecycleMetrics {
	pub fn new() -> Self {
		let classes = LifecycleClass::all().iter().map(|class| (*class, ClassCounters::default())).collect();
		Self {
			classes: Arc::new(classes),
		}
	}

	fn counters(&self, class: LifecycleClass) -> Option<&ClassCounters> {
		self.classes.get(&class)
	}

	pub fn record_liveness(&self, class: LifecycleClass) {
		if let Some(counters) = self.counters(class) {
			counters.slices.fetch_add(1, Ordering::Relaxed);
		}
	}

	pub fn record_reclamation(
		&self,
		class: LifecycleClass,
		floor: Option<(Floor, FloorTerm)>,
		work_done: u64,
		backlog_hint: u64,
	) -> StuckOnset {
		let Some(counters) = self.counters(class) else {
			return StuckOnset::Quiet;
		};
		counters.work_done.fetch_add(work_done, Ordering::Relaxed);
		counters.backlog_hint.store(backlog_hint, Ordering::Relaxed);
		counters.binding.store(encode_binding(floor.map(|(_, binding)| binding)), Ordering::Relaxed);

		match floor {
			Some((floor, binding)) if binding.is_clock_driven() => {
				let key = floor.monotonic_key();
				counters.floor_version.store(key, Ordering::Relaxed);
				counters.record_starvation(key, binding, work_done, backlog_hint)
			}
			_ => counters.record_pinning(floor, work_done, backlog_hint),
		}
	}

	pub fn record_budget_exhausted(&self, class: LifecycleClass) {
		if let Some(counters) = self.counters(class) {
			counters.budget_exhausted_slices.fetch_add(1, Ordering::Relaxed);
		}
	}

	pub fn record_gated(&self, class: LifecycleClass) {
		if let Some(counters) = self.counters(class) {
			counters.gated_slices.fetch_add(1, Ordering::Relaxed);
		}
	}

	pub fn record_abandoned_partition_cleanup(&self, class: LifecycleClass) {
		if let Some(counters) = self.counters(class) {
			counters.abandoned_partition_cleanups.fetch_add(1, Ordering::Relaxed);
		}
	}

	pub fn snapshot(&self, class: LifecycleClass) -> ClassSnapshot {
		self.counters(class).map(ClassCounters::snapshot).unwrap_or_default()
	}

	pub fn report(&self) -> Vec<(LifecycleClass, ClassSnapshot)> {
		self.classes.iter().map(|(class, counters)| (*class, counters.snapshot())).collect()
	}
}

fn encode_binding(term: Option<FloorTerm>) -> u64 {
	term.map(|term| term.index() as u64 + 1).unwrap_or(0)
}

fn decode_binding(encoded: u64) -> Option<FloorTerm> {
	FloorTerm::from_index(encoded.checked_sub(1)? as usize)
}

#[cfg(test)]
mod tests;
