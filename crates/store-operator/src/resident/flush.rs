// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	mem,
	sync::{Arc, atomic::Ordering},
};

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::due::{FORGOTTEN_AT_FLUSH, ForgetPassQueueKey},
			state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
		},
		typed::direction::Desc,
	},
	state::typed::SuffixBytes,
};
#[cfg(reifydb_assertions)]
use reifydb_runtime::sync::mutex::MutexGuard;
use reifydb_runtime::sync::rwlock::{RwLockReadGuard, RwLockWriteGuard};
use reifydb_value::{byte_size::ByteSize, reifydb_assertions};
use tracing::instrument;

#[cfg(reifydb_assertions)]
use crate::resident::{
	bucket::BucketTotals,
	slot::{Slot, SlotInner},
};
use crate::{
	error::StoreOperatorError,
	persistent::{Apply, Enumerate, Persistent},
	range::RangeSink,
	resident::{
		FILTER_KEYS_MIN, FORGET_CHUNK_GROUPS, FrozenSet, Resident, bucket, invalidate_flushed, staged_hash,
		staged_write, state_hash,
	},
	types::FlushBatch,
};

impl Resident {
	#[instrument(name = "store::operator::resident::flush_acquire", level = "debug", skip_all)]
	pub fn flush_guard(&self) -> RwLockWriteGuard<'_, ()> {
		self.shared.drain.write()
	}

	pub fn apply_guard(&self) -> RwLockReadGuard<'_, ()> {
		self.shared.drain.read()
	}

	#[cfg(any(test, feature = "testing"))]
	pub fn take_for_flush(&self) -> Option<Arc<FlushBatch>> {
		let frozen = self.swap_pending()?;
		Some(self.frozen_batch(frozen))
	}

	#[cfg(any(test, feature = "testing"))]
	pub fn settle_flush(&self, batch: Arc<FlushBatch>) {
		self.settle(&batch);
	}

	#[instrument(name = "store::operator::resident::pending", level = "trace", skip(self))]
	pub fn pending(&self) -> bool {
		let staged = {
			let global = self.shared.global.lock();
			!global.checkpoints.is_empty() || !global.drops.is_empty()
		};
		staged || self.shared.dirty.load(Ordering::Relaxed) > 0
	}

	#[instrument(name = "store::operator::resident::flush_all", level = "debug", skip_all)]
	pub fn flush_all(&self) {
		let _flusher = self.shared.flusher.lock();
		if self.device_absent() {
			return;
		}
		let mut flushed = false;
		while self.flush_pass() {
			flushed = true;
		}
		if !flushed {
			self.advance_idle();
		}
	}

	#[instrument(name = "store::operator::resident::flush_once", level = "debug", skip_all)]
	pub fn flush_once(&self) {
		let _flusher = self.shared.flusher.lock();
		if self.device_absent() {
			return;
		}
		if !self.flush_pass() {
			self.advance_idle();
		}
	}

	fn flush_pass(&self) -> bool {
		let taken = {
			let _staging = self.flush_guard();
			self.swap_pending()
		};
		let Some(frozen) = taken else {
			return false;
		};
		let batch = self.frozen_batch(frozen);
		self.persist(&batch).expect("operator state flush must persist; a dropped batch loses buffered rows");
		{
			let _staging = self.flush_guard();
			self.settle(&batch);
		}
		self.forget_resident(&batch);
		true
	}

	fn forget_resident(&self, batch: &FlushBatch) {
		if batch.forgotten.is_empty() {
			return;
		}
		let mut by_operator: BTreeMap<OperatorId, Vec<GroupId>> = BTreeMap::new();
		for (operator, group) in &batch.forgotten {
			by_operator.entry(*operator).or_default().push(*group);
		}
		for (operator, groups) in by_operator {
			if let Some(sinks) = self.shared.sinks.get() {
				for group in &groups {
					sinks.range.invalidate_group(operator, *group, KeyspaceMask::data());
				}
				let queued: Vec<GroupStateKey> = groups
					.iter()
					.map(|group| {
						GroupStateKey::new(
							GroupId::ROOT,
							KeyspaceId::FORGET_PASS_QUEUE,
							ForgetPassQueueKey {
								group: Desc(*group),
							}
							.to_suffix_bytes(),
						)
					})
					.collect();
				let keys: Vec<_> = queued.iter().map(GroupStateKey::as_encoded).collect();
				sinks.range.retract_run(operator, &keys);
			}
			let Some(slot) = self.shared.slot(operator) else {
				continue;
			};
			for chunk in groups.chunks(FORGET_CHUNK_GROUPS) {
				let mut inner = slot.inner.lock();
				let (_, tombstones, freed) = inner.buckets.forget_groups(operator, chunk);
				self.shared.budget.release(freed);
				self.shared.release_tombstones(tombstones);
			}
		}
	}

	fn advance_idle(&self) {
		let Some(checkpoint) = self.checkpoint() else {
			return;
		};
		let head = checkpoint.durable_head().unwrap_or_else(|err| {
			panic!("operator idle flush could not read the commit log durable head: {err}")
		});
		{
			let _staging = self.flush_guard();
			if self.shared.in_flight.load(Ordering::SeqCst) != 0 || self.pending() {
				return;
			}
		}
		let Some(head) = head else {
			return;
		};
		if self.shared.last_saved.lock().is_some_and(|last| head <= last) {
			return;
		}
		let marker = Arc::new(FlushBatch {
			through: Some(head),
			..FlushBatch::default()
		});
		self.persist(&marker).expect("operator idle flush must persist its saved lsn marker");
		let mut applied = self.shared.applied.lock();
		*applied = (*applied).max(Some(head));
	}

	fn arm_filter(&self) {
		if self.shared.filter_decided.load(Ordering::Acquire) {
			return;
		}
		let Some(sinks) = self.shared.sinks.get() else {
			return;
		};
		let operators = match sinks.persistent.operators() {
			Ok(operators) => operators,
			Err(StoreOperatorError::Closed) => return,
			Err(err) => panic!("operator enumeration failed while arming the key filter: {err}"),
		};
		if self.shared.filter_decided.swap(true, Ordering::AcqRel) || !operators.is_empty() {
			return;
		}
		let handle = self.shared.filter.begin_rebuild(FILTER_KEYS_MIN);
		self.shared.filter.commit_rebuild(handle);
		if let Some(start) = self.shared.filter_check.lock().take() {
			start();
		}
	}

	#[instrument(name = "store::operator::resident::swap_pending", level = "debug", skip_all)]
	fn swap_pending(&self) -> Option<FrozenSet> {
		self.arm_filter();
		let mut rows: Vec<(OperatorId, KeyspaceId, Box<dyn bucket::FrozenRows>)> = Vec::new();
		let mut touched: Vec<OperatorId> = Vec::new();
		let mut staged = 0usize;
		let mut bytes = ByteSize::ZERO;
		for operator in self.shared.operators() {
			let Some(slot) = self.shared.slot(operator) else {
				continue;
			};
			let frozen = slot.inner.lock().buckets.freeze();
			if frozen.rows.is_empty() {
				continue;
			}
			staged += frozen.count;
			bytes = bytes.saturating_add(frozen.bytes);
			touched.push(operator);
			rows.extend(frozen.rows.into_iter().map(|(keyspace, frozen)| (operator, keyspace, frozen)));
		}
		#[cfg(test)]
		{
			let interlock = self.shared.stage_interlock.lock().take();
			if let Some(interlock) = interlock {
				interlock();
			}
		}
		self.shared.release_dirty(staged);
		self.shared.release_dirty_bytes(bytes);

		let mut global = self.shared.global.lock();
		if rows.is_empty() && global.checkpoints.is_empty() && global.drops.is_empty() {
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
		self.shared.publish_drops(&global);
		global.in_flight_operators = touched;
		global.flushing = true;
		Some(FrozenSet {
			rows,
			checkpoints,
			drops,
			bytes,
			through,
		})
	}

	#[instrument(name = "store::operator::resident::frozen_batch", level = "debug", skip_all)]
	fn frozen_batch(&self, frozen: FrozenSet) -> Arc<FlushBatch> {
		let FrozenSet {
			rows,
			checkpoints,
			drops,
			bytes,
			through,
		} = frozen;
		let mut writes = Vec::new();
		let mut forgotten = Vec::new();
		let mut hashes: Vec<u64> = Vec::new();
		for (operator, keyspace, frozen) in &rows {
			frozen.for_each(&mut |group, suffix, post| {
				if *keyspace == KeyspaceId::FORGET_PASS_QUEUE
					&& post.as_ref().is_some_and(|row| row.body() == FORGOTTEN_AT_FLUSH)
				{
					let key = <ForgetPassQueueKey as SuffixBytes>::from_suffix_bytes(suffix)
						.expect("a forget pass queue row carries a forget pass queue key");
					forgotten.push((*operator, key.group.0));
					return;
				}
				writes.push((
					*operator,
					GroupStateKey::new(group, *keyspace, suffix),
					staged_write(post.clone()),
				));
				hashes.push(state_hash(*operator, *keyspace, group, suffix));
			});
		}
		self.shared.filter.add_many(&hashes);
		Arc::new(FlushBatch {
			writes,
			checkpoints,
			drops,
			forgotten,
			bytes,
			through,
		})
	}

	fn device_absent(&self) -> bool {
		self.shared.sinks.get().is_some_and(|sinks| sinks.persistent.is_absent())
	}

	#[instrument(name = "store::operator::resident::persist", level = "debug", skip_all)]
	fn persist(&self, batch: &Arc<FlushBatch>) -> Result<(), StoreOperatorError> {
		#[cfg(test)]
		{
			let interlock = self.shared.persist_interlock.lock().take();
			if let Some(interlock) = interlock {
				interlock();
			}
		}
		let sinks = self
			.shared
			.sinks
			.get()
			.expect("the operator resident state flushed before its sinks were attached");
		let durable = match batch.through {
			Some(through) => Some(through),
			None if !batch.writes.is_empty() && self.checkpoint().is_some() => *self.shared.applied.lock(),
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
		Apply::apply(&sinks.persistent, batch)?;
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
			*self.shared.last_saved.lock() = Some(through);
		}
		self.shared.filter.add_many(
			&batch.writes.iter().map(|(operator, key, _)| staged_hash(*operator, key)).collect::<Vec<_>>(),
		);
		invalidate_flushed(&sinks.range, batch);
		Ok(())
	}

	#[instrument(name = "store::operator::resident::settle", level = "debug", skip_all)]
	fn settle(&self, batch: &FlushBatch) {
		{
			let mut global = self.shared.global.lock();
			for operator in global.in_flight_operators.clone() {
				let Some(slot) = self.shared.slot(operator) else {
					continue;
				};
				let mut inner = slot.inner.lock();
				let before_tombstones = inner.buckets.tombstone_count();
				inner.buckets.settle_flushing();
				self.shared.charge_tombstones(
					inner.buckets.tombstone_count().saturating_sub(before_tombstones),
				);
			}
			global.in_flight_operators.clear();
			for flow in batch.checkpoints.keys() {
				global.first_unflushed.remove(flow);
			}
			global.in_flight_checkpoints.clear();
			global.in_flight_drops.clear();
			self.shared.publish_drops(&global);
		}
		self.shared.triggered.store(false, Ordering::Release);

		{
			let mut metrics = self.shared.metrics.lock();
			metrics.slices += 1;
			metrics.persisted += batch.writes.len() as u64;
			metrics.released = metrics.released.saturating_add(batch.bytes);
		}

		reifydb_assertions! {
			let slots: Vec<Arc<Slot>> =
				self.shared.operators().into_iter().filter_map(|operator| self.shared.slot(operator)).collect();
			let held: Vec<MutexGuard<'_, SlotInner>> = slots.iter().map(|slot| slot.inner.lock()).collect();
			assert_eq!(
				self.shared.operator_count(),
				self.shared.slots.len() as u64,
				"store::operator::resident operator count drifted from its slots, so every operator's share of the budget is wrong"
			);
			let mut resident = BucketTotals::default();
			for inner in &held {
				let walked = inner.buckets.walked_totals();
				assert_eq!(
					inner.buckets.totals(), walked,
					"store::operator::resident running totals of operator {} drifted from its buckets",
					inner.operator.0
				);
				resident.shift(BucketTotals::default(), walked);
			}
			let counted = self.shared.budget.used();
			let walked = resident.footprint;
			assert_eq!(
				counted, walked,
				"store::operator::resident resident state byte counter drifted: the budget carries {}, the resident set walks to {}",
				counted, walked
			);
			let counted = self.shared.tombstones.load(Ordering::Relaxed) as usize;
			let walked = resident.tombstones;
			assert_eq!(
				counted, walked,
				"store::operator::resident tombstone counter drifted: the budget carries {}, the resident set walks to {}",
				counted, walked
			);
			let counted = self.shared.dirty.load(Ordering::Relaxed) as usize;
			let walked = resident.dirty;
			assert_eq!(
				counted, walked,
				"store::operator::resident dirty entry counter drifted: the counter carries {}, the resident set walks to {}",
				counted, walked
			);
			let counted = self.shared.dirty_footprint();
			let walked = resident.dirty_footprint;
			assert_eq!(
				counted, walked,
				"store::operator::resident dirty byte counter drifted: the counter carries {}, the resident set walks to {}",
				counted, walked
			);
		}

		self.shared.global.lock().flushing = false;
		self.shared.evict_parked.store(false, Ordering::Release);
		self.advance_sweep_schedule();
		self.wake_evictor();
	}
}
