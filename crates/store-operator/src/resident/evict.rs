// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, mem, sync::atomic::Ordering};

use reifydb_core::interface::catalog::flow::OperatorId;
use reifydb_value::byte_size::ByteSize;
use tracing::{Span, field::Empty, instrument};

use crate::{
	actor::resident_evict::EvictMessage,
	resident::{CLOCK_PASSES, LOCAL_LOW_WATER_PERCENT, Resident, STARVATION_FLUSHES},
};

impl Resident {
	#[instrument(name = "store::operator::resident::evict_to_capacity", level = "debug", skip_all, fields(evicted = Empty, freed = Empty))]
	pub fn evict_to_capacity(&self) -> (usize, ByteSize) {
		self.shared.evict_pending.store(false, Ordering::Release);
		let mut evicted = 0usize;
		let mut freed = ByteSize::ZERO;
		let mut targets = self.shared.take_sweep_targets();
		let (pressure_bytes, pressure_tombstones) = self.overshoot();
		if !targets.is_empty() || pressure_bytes.as_bytes() > 0 || pressure_tombstones > 0 {
			targets.append(&mut self.shared.starved_operators.lock());
		}
		for _ in 0..CLOCK_PASSES {
			let (mut bytes, mut entries) = self.overshoot();
			if bytes.as_bytes() == 0 && entries == 0 && targets.is_empty() {
				break;
			}
			let (count, released) = self.sweep(&targets, &mut bytes, &mut entries);
			evicted += count;
			freed = freed.saturating_add(released);
		}
		self.park_over_cap(&targets);
		let (bytes, tombstones) = self.overshoot();
		self.shared.evict_parked.store(bytes.as_bytes() > 0 || tombstones > 0, Ordering::Release);
		if evicted > 0 {
			let mut metrics = self.shared.metrics.lock();
			metrics.evicted += evicted as u64;
			metrics.reclaimed = metrics.reclaimed.saturating_add(freed.as_bytes());
		}
		let span = Span::current();
		span.record("evicted", evicted);
		span.record("freed", freed.as_bytes());
		(evicted, freed)
	}

	fn park_over_cap(&self, targets: &BTreeSet<OperatorId>) {
		let (local_budget, local_tombstone_limit) = self.shared.local_caps(self.shared.slots.len() as u64);
		for operator in targets {
			let Some(slot) = self.shared.slot(*operator) else {
				continue;
			};
			let mut inner = slot.inner.lock();
			inner.parked = inner.buckets.footprint().as_bytes() > local_budget.as_bytes()
				|| inner.buckets.tombstone_count() > local_tombstone_limit as usize;
		}
	}

	fn overshoot(&self) -> (ByteSize, usize) {
		let bytes = self.shared.budget.used().saturating_sub(self.shared.budget.limit());
		let tombstones =
			self.shared.tombstones.load(Ordering::Relaxed).saturating_sub(self.shared.tombstone_limit);
		(bytes, tombstones as usize)
	}

	#[instrument(
		name = "store::operator::resident::sweep",
		level = "trace",
		skip(self, targets, bytes, tombstones)
	)]
	fn sweep(
		&self,
		targets: &BTreeSet<OperatorId>,
		bytes: &mut ByteSize,
		tombstones: &mut usize,
	) -> (usize, ByteSize) {
		let operators = self.shared.operators();
		if operators.is_empty() {
			return (0, ByteSize::ZERO);
		}
		let _accounting = self.shared.accounting.read();
		let start = self.shared.sweep_cursor.fetch_add(1, Ordering::Relaxed) as usize % operators.len();
		let (local_budget, local_tombstone_limit) = self.shared.local_caps(operators.len() as u64);
		let mut evicted = 0usize;
		let mut freed = ByteSize::ZERO;
		let low_water_bytes = local_budget.as_bytes() / 100 * LOCAL_LOW_WATER_PERCENT;
		let low_water_tombstones = local_tombstone_limit as usize / 100 * LOCAL_LOW_WATER_PERCENT as usize;
		let visits: Vec<OperatorId> = if bytes.as_bytes() > 0 || *tombstones > 0 {
			(0..operators.len()).map(|offset| operators[(start + offset) % operators.len()]).collect()
		} else {
			targets.iter().copied().collect()
		};
		for operator in visits {
			let Some(slot) = self.shared.slot(operator) else {
				continue;
			};
			let mut inner = slot.inner.lock();
			let before_tombstones = inner.buckets.tombstone_count();
			let is_target = targets.contains(&operator);
			let local_byte_overage = if is_target {
				inner.buckets.footprint().as_bytes().saturating_sub(low_water_bytes)
			} else {
				0
			};
			let local_tombstone_overage = if is_target {
				before_tombstones.saturating_sub(low_water_tombstones)
			} else {
				0
			};
			let global_deficit_remains = bytes.as_bytes() > 0 || *tombstones > 0;
			let starved = is_target && inner.flushes_since_swept >= STARVATION_FLUSHES;
			if !global_deficit_remains
				&& local_byte_overage == 0 && local_tombstone_overage == 0
				&& !starved
			{
				continue;
			}
			let (count, released) = if global_deficit_remains {
				inner.buckets.evict_clean(bytes, tombstones)
			} else if starved {
				inner.flushes_since_swept = 0;
				let mut unlimited_bytes = ByteSize::from_bytes(u64::MAX);
				let mut unlimited_tombstones = usize::MAX;
				inner.buckets.evict_clean(&mut unlimited_bytes, &mut unlimited_tombstones)
			} else {
				let mut local_bytes = ByteSize::from_bytes(local_byte_overage);
				let mut local_tombstones = local_tombstone_overage;
				inner.buckets.evict_clean(&mut local_bytes, &mut local_tombstones)
			};
			self.shared.budget.release(released);
			self.shared.release_entries(count);
			self.shared
				.release_tombstones(before_tombstones.saturating_sub(inner.buckets.tombstone_count()));
			evicted += count;
			freed = freed.saturating_add(released);
			let evicted_rows = inner.buckets.take_evicted();
			drop(inner);
			drop(evicted_rows);
		}
		(evicted, freed)
	}
}

impl Resident {
	pub(crate) fn advance_sweep_schedule(&self) {
		for operator in self.shared.operators() {
			let Some(slot) = self.shared.slot(operator) else {
				continue;
			};
			let mut inner = slot.inner.lock();
			inner.flushes_since_swept = inner.flushes_since_swept.saturating_add(1);
			let was_parked = mem::take(&mut inner.parked);
			let starved = inner.flushes_since_swept >= STARVATION_FLUSHES;
			drop(inner);
			if was_parked {
				self.shared.mark_sweep_target(operator);
			}
			if starved {
				self.shared.starved_operators.lock().insert(operator);
			}
		}
	}

	pub(crate) fn wake_evictor(&self) {
		if !self.shared.budget.over_budget()
			&& !self.shared.over_tombstone_limit()
			&& !self.shared.sweep_targets_pending.load(Ordering::Acquire)
		{
			return;
		}
		if self.shared.evict_parked.load(Ordering::Acquire) {
			return;
		}
		if self.shared.evict_pending.swap(true, Ordering::AcqRel) {
			return;
		}
		self.shared.metrics.lock().evict_wakes += 1;
		let evictor = self.shared.evictor.lock().clone();
		match evictor {
			Some(evictor) => evictor.wake(EvictMessage::Pressure),
			None => {
				self.evict_to_capacity();
			}
		}
	}
}
