// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::atomic::Ordering};

use reifydb_core::interface::{
	catalog::flow::{FlowId, OperatorId},
	operator::FlowCheckpoint,
};
use reifydb_wal::lsn::Lsn;
use tracing::instrument;

use crate::{
	actor::resident_flush::FlushMessage,
	resident::{Resident, clear_drop, drop_operator, record_state, slot::SlotInner, write_operator},
	types::{DropMarker, OperatorWrite},
};

impl Resident {
	pub fn apply_batch_with_checkpoints(
		&self,
		writes: &[OperatorWrite],
		checkpoints: &[(FlowId, FlowCheckpoint)],
		checkpoint_deletes: &[FlowId],
		lsn: Option<Lsn>,
	) {
		if let Some(lsn) = lsn {
			let mut applied = self.shared.applied.lock();
			*applied = (*applied).max(Some(lsn));
		}
		if writes.is_empty() && checkpoints.is_empty() && checkpoint_deletes.is_empty() {
			return;
		}
		self.record_writes(writes);
		if !checkpoints.is_empty() || !checkpoint_deletes.is_empty() {
			{
				let mut global = self.shared.global.lock();
				for (flow, checkpoint) in checkpoints {
					global.checkpoints.insert(*flow, Some(*checkpoint));
					global.first_unflushed.entry(*flow).or_insert(checkpoint.lsn);
				}
				for flow in checkpoint_deletes {
					global.checkpoints.insert(*flow, None);
					global.first_unflushed.remove(flow);
				}
			}
		}
		self.observe_write();
	}

	#[instrument(name = "store::operator::resident::record_writes", level = "trace", skip(self, writes), fields(write_count = writes.len()))]
	fn record_writes(&self, writes: &[OperatorWrite]) {
		let mut grouped: BTreeMap<OperatorId, Vec<&OperatorWrite>> = BTreeMap::new();
		for write in writes {
			grouped.entry(write_operator(write)).or_default().push(write);
		}
		let (local_budget, local_tombstone_limit) = self.shared.local_caps(self.shared.slots.len() as u64);
		for (operator, group) in grouped {
			let slot = self.shared.slot_or_create(operator);
			let _accounting = self.shared.accounting.read();
			let mut inner = slot.inner.lock();
			let before = inner.buckets.totals();
			for write in group {
				self.apply_write(&mut inner, write);
			}
			let after = inner.buckets.totals();
			self.shared.budget.charge(after.footprint.saturating_sub(before.footprint));
			self.shared.budget.release(before.footprint.saturating_sub(after.footprint));
			self.shared.charge_entries(after.entries.saturating_sub(before.entries));
			self.shared.release_entries(before.entries.saturating_sub(after.entries));
			self.shared.charge_tombstones(after.tombstones.saturating_sub(before.tombstones));
			self.shared.release_tombstones(before.tombstones.saturating_sub(after.tombstones));
			self.shared.charge_dirty(after.dirty.saturating_sub(before.dirty));
			self.shared.release_dirty(before.dirty.saturating_sub(after.dirty));
			self.shared.charge_dirty_bytes(after.dirty_footprint.saturating_sub(before.dirty_footprint));
			self.shared.release_dirty_bytes(before.dirty_footprint.saturating_sub(after.dirty_footprint));
			if !inner.parked
				&& (after.footprint.as_bytes() > local_budget.as_bytes()
					|| after.tombstones as u64 > local_tombstone_limit)
			{
				self.shared.mark_sweep_target(operator);
			}
		}
	}

	pub fn record_drop(&self, marker: DropMarker) {
		let _staging = self.flush_guard();
		let operator = drop_operator(&marker);
		{
			let mut global = self.shared.global.lock();
			global.drops.push(marker);
			self.shared.publish_drops(&global);
		}
		let Some(slot) = self.shared.slot(operator) else {
			return;
		};
		let _accounting = self.shared.accounting.read();
		let mut inner = slot.inner.lock();
		let before = inner.buckets.footprint();
		let before_entries = inner.buckets.entry_count();
		let before_tombstones = inner.buckets.tombstone_count();
		let before_dirty = inner.buckets.dirty_count();
		let before_dirty_bytes = inner.buckets.dirty_footprint();
		clear_drop(&mut inner, marker);
		let after = inner.buckets.footprint();
		let after_entries = inner.buckets.entry_count();
		let after_tombstones = inner.buckets.tombstone_count();
		let after_dirty = inner.buckets.dirty_count();
		let after_dirty_bytes = inner.buckets.dirty_footprint();
		self.shared.budget.release(before.saturating_sub(after));
		self.shared.release_entries(before_entries.saturating_sub(after_entries));
		self.shared.release_tombstones(before_tombstones.saturating_sub(after_tombstones));
		self.shared.release_dirty(before_dirty.saturating_sub(after_dirty));
		self.shared.release_dirty_bytes(before_dirty_bytes.saturating_sub(after_dirty_bytes));
	}
}

impl Resident {
	fn observe_write(&self) {
		self.wake_evictor();
		if !self.shared.over_dirty_budget() {
			return;
		}
		if self.shared.triggered.swap(true, Ordering::AcqRel) {
			return;
		}
		self.shared.metrics.lock().wakes += 1;
		let waker = self.shared.waker.lock().clone();
		if let Some(waker) = waker {
			waker.wake(FlushMessage::Pressure);
		}
	}

	fn apply_write(&self, inner: &mut SlotInner, write: &OperatorWrite) {
		match write {
			OperatorWrite::Insert {
				key,
				post,
				..
			} => inner.insert_state(key.as_encoded().clone(), Some(post.clone())),
			OperatorWrite::Replace {
				key,
				post,
				..
			} => record_state(inner, key.as_encoded().clone(), Some(post.clone())),
			OperatorWrite::Remove {
				key,
				..
			} => {
				if inner.erase_state(key.as_encoded()) {
					#[cfg(reifydb_assertions)]
					self.assert_erasable(inner, key.as_encoded());
					return;
				}
				if inner.lookup(key.as_encoded()).is_none()
					&& self.never_persisted(inner.operator, key.as_encoded())
				{
					#[cfg(reifydb_assertions)]
					self.assert_erasable(inner, key.as_encoded());
					return;
				}
				record_state(inner, key.as_encoded().clone(), None)
			}
		}
	}
}
