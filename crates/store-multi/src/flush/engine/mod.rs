// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_codec::{key::encoded::EncodedKey, row::shape::id::RowShapeId};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_core::interface::store::EntryKind;
use reifydb_core::interface::store::WalCheckpoint;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_model::interface::catalog::{id::durability::Durability, storage::StorageId};
use reifydb_model::lifecycle::floor::FlushFloor;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_model::lifecycle::progress::Progress;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_model::{common::CommitVersion, default};
use reifydb_runtime::{
	context::clock::Clock,
	sync::{mutex::Mutex, rwlock::RwLock},
};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_store_commit::TierBatch;
use reifydb_store_commit::store::CommitStore;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_store_commit::store::EvictedVersion;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_value::byte_size::ByteSize;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_value::error::ValueError;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use reifydb_value::{reifydb_assertions, util::cowvec::CowVec};
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use tracing::{debug, instrument};

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::store::StandardMultiStore;
use crate::tier::{persistent::MultiPersistentTier, point::MultiPointTier, range::MultiRangeTier};

#[derive(Default)]
pub struct FlushEngineState {
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	resume_from: Option<EntryKind>,
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	resume_keys: HashMap<EntryKind, EncodedKey>,
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	synced_through: Option<CommitVersion>,
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pass_cutoff: Option<CommitVersion>,
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	saved: Option<CommitVersion>,
}

#[allow(dead_code)]
pub struct FlushEngine {
	commit: CommitStore,
	persistent: MultiPersistentTier,
	checkpoint: Arc<OnceLock<Arc<dyn WalCheckpoint>>>,
	flush_floor: Arc<RwLock<Option<Arc<dyn FlushFloor>>>>,
	point: Option<MultiPointTier>,
	range: Option<MultiRangeTier>,
	clock: Clock,
	sweep_lock: Mutex<FlushEngineState>,
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
type EvictablePersist = Vec<(EncodedKey, CommitVersion, Option<CowVec<u8>>)>;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
type EvictableDrop = Vec<(EncodedKey, CommitVersion)>;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
type EvictablePartition = (EvictablePersist, EvictableDrop);

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub struct SweepOutcome {
	pub progress: Progress,
	pub reclaimed: u64,
	pub backlog: u64,
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl FlushEngine {
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		commit: CommitStore,
		persistent: MultiPersistentTier,
		checkpoint: Arc<OnceLock<Arc<dyn WalCheckpoint>>>,
		flush_floor: Arc<RwLock<Option<Arc<dyn FlushFloor>>>>,
		clock: Clock,
	) -> Self {
		Self {
			commit,
			persistent,
			checkpoint,
			flush_floor,
			point: None,
			range: None,
			clock,
			sweep_lock: Mutex::new(FlushEngineState::default()),
		}
	}

	pub fn with_point(mut self, point: Option<MultiPointTier>) -> Self {
		self.point = point;
		self
	}

	pub fn with_range(mut self, range: Option<MultiRangeTier>) -> Self {
		self.range = range;
		self
	}

	pub fn sweep_slice(&self, budget: ByteSize) -> SweepOutcome {
		let mut state = self.sweep_lock.lock();
		let (progress, reclaimed) = match self.eviction_cutoff() {
			Some(cutoff) => self
				.sweep_once(&mut state, cutoff, budget)
				.expect("flush sweep: persist failed on a live persistent tier"),
			None => (Progress::Exhausted, 0),
		};
		if let Some(range) = &self.range {
			range.relieve();
		}
		SweepOutcome {
			progress,
			reclaimed,
			backlog: self.buffered_entries(),
		}
	}

	pub fn buffered_bytes(&self) -> ByteSize {
		self.commit
			.table_tallies()
			.into_iter()
			.filter(|(kind, _)| !matches!(kind, EntryKind::VolatileState(_)))
			.fold(ByteSize::ZERO, |total, (_, tallies)| total.saturating_add(tallies.resident_bytes))
	}

	fn buffered_entries(&self) -> u64 {
		self.commit.list_all_entry_kinds().iter().map(|kind| self.commit.resident_entries(*kind)).sum()
	}

	pub fn flush_pending(&self) {
		let mut guard = self.sweep_lock.lock();
		guard.resume_keys.clear();
		if let Some(cutoff) = self.eviction_cutoff() {
			while self
				.sweep_once(&mut guard, cutoff, default::store::multi_flush_budget())
				.expect("flush sweep: persist failed on a live persistent tier")
				.0
				.is_yielded()
			{}
		}
	}

	pub fn flush_all(&self) {
		self.flush_below(CommitVersion(u64::MAX));
	}

	pub fn flush_below(&self, cutoff: CommitVersion) {
		let mut guard = self.sweep_lock.lock();
		guard.resume_keys.clear();
		while self
			.sweep_once(&mut guard, cutoff, default::store::multi_flush_budget())
			.expect("flush sweep: persist failed on a live persistent tier")
			.0
			.is_yielded()
		{}
	}

	pub fn sync_commit_log(&self) -> Result<(), ValueError> {
		self.checkpoint().make_durable()?;
		Ok(())
	}

	#[instrument(name = "store::multi::flush::remove_storage", level = "debug", skip(self), fields(storage = ?storage, batch = batch))]
	pub fn remove_storage(&self, storage: StorageId, batch: usize) -> Result<Progress, ValueError> {
		let mut state = self.sweep_lock.lock();
		match self.remove_persistent(storage, batch) {
			Ok(Progress::Exhausted) => {}
			Ok(Progress::Yielded) => return Ok(Progress::Yielded),
			Err(_) if self.persistent.is_shut_down() => return Ok(Progress::Exhausted),
			Err(e) => return Err(e),
		}
		for range in StandardMultiStore::helper_ranges(storage) {
			if self.commit.remove_range(EntryKind::Multi, &range, batch).is_yielded() {
				return Ok(Progress::Yielded);
			}
		}
		for kind in self.commit.list_all_entry_kinds() {
			if StandardMultiStore::storage_of(kind) == Some(storage) {
				state.resume_keys.remove(&kind);
				self.commit.remove_kind(kind);
			}
		}
		if let Some(point) = &self.point {
			point.invalidate_storage(storage);
		}
		if let Some(range) = &self.range {
			range.invalidate_storage(storage);
		}
		Ok(Progress::Exhausted)
	}

	fn remove_persistent(&self, storage: StorageId, batch: usize) -> Result<Progress, ValueError> {
		let sqlite = self.persistent.sqlite_storage();
		let tables = sqlite.list_current_entries()?;
		if tables.contains(&EntryKind::Multi) {
			for range in StandardMultiStore::helper_ranges(storage) {
				if sqlite.remove_range(EntryKind::Multi, &range, batch)?.is_yielded() {
					return Ok(Progress::Yielded);
				}
			}
		}
		for table in tables {
			if StandardMultiStore::storage_of(table) == Some(storage)
				&& sqlite.remove_table(table, batch)?.is_yielded()
			{
				return Ok(Progress::Yielded);
			}
		}
		Ok(Progress::Exhausted)
	}

	#[instrument(name = "store::multi::flush::remove_row_shapes", level = "debug", skip_all, fields(shapes = shapes.len()))]
	pub fn remove_row_shapes(&self, shapes: &[RowShapeId]) -> Result<(), ValueError> {
		let _state = self.sweep_lock.lock();
		match self.remove_persistent_row_shapes(shapes) {
			Ok(()) => {}
			Err(_) if self.persistent.is_shut_down() => return Ok(()),
			Err(e) => return Err(e),
		}
		StandardMultiStore::remove_buffered_row_shapes(&self.commit, shapes);
		Ok(())
	}

	fn remove_persistent_row_shapes(&self, shapes: &[RowShapeId]) -> Result<(), ValueError> {
		let sqlite = self.persistent.sqlite_storage();
		if !sqlite.list_current_entries()?.contains(&EntryKind::Multi) {
			return Ok(());
		}
		for shape in shapes {
			let removed =
				sqlite.remove_ranges(EntryKind::Multi, &StandardMultiStore::row_shape_ranges(*shape))?;
			if let Some(point) = &self.point {
				point.remove(EntryKind::Multi, &removed);
			}
		}
		Ok(())
	}

	fn eviction_cutoff(&self) -> Option<CommitVersion> {
		let cutoff = self.flush_floor.read().as_ref()?.floor();
		if cutoff.0 == 0 {
			return None;
		}
		Some(cutoff)
	}

	fn checkpoint(&self) -> &Arc<dyn WalCheckpoint> {
		self.checkpoint
			.get()
			.expect("flush ran before the commit log checkpoint was attached to the multi store")
	}

	#[instrument(name = "store::multi::flush::sweep_once", level = "debug", skip_all)]
	fn sweep_once(
		&self,
		state: &mut FlushEngineState,
		cutoff: CommitVersion,
		budget: ByteSize,
	) -> Result<(Progress, u64), ValueError> {
		let synced = match state.synced_through {
			Some(synced) if synced >= cutoff => synced,
			_ => {
				let durable = self.checkpoint().make_durable()?;
				state.synced_through = Some(durable);
				durable
			}
		};
		let cutoff = cutoff.min(synced);
		state.pass_cutoff = Some(state.pass_cutoff.map_or(cutoff, |pass| pass.min(cutoff)));

		let mut entry_kinds = self.list_evictable_kinds();
		if let Some(resume) = state.resume_from
			&& let Some(index) = entry_kinds.iter().position(|kind| *kind == resume)
		{
			entry_kinds.rotate_left(index);
		}
		state.resume_from = None;

		let mut remaining = budget;
		let mut more = false;
		let mut plan: Vec<(EntryKind, bool, EvictablePartition, Option<EncodedKey>)> = Vec::new();
		let mut batches: HashMap<CommitVersion, TierBatch> = HashMap::new();
		for kind in entry_kinds {
			if remaining == ByteSize::ZERO {
				more = true;
				state.resume_from = Some(kind);
				break;
			}
			let (to_persist, to_drop, consumed, next) =
				self.collect_evictable(kind, cutoff, remaining, state.resume_keys.get(&kind));
			if to_persist.is_empty() && to_drop.is_empty() {
				state.resume_keys.remove(&kind);
				continue;
			}
			remaining = remaining.saturating_sub(consumed);
			more |= next.is_some();
			let persistent_object = kind.durability() == Durability::Persistent;
			if persistent_object {
				for (key, version, value) in &to_persist {
					batches.entry(*version)
						.or_default()
						.entry(kind)
						.or_default()
						.push((key.clone(), value.clone()));
				}
			}
			plan.push((kind, persistent_object, (to_persist, to_drop), next));
		}
		let marker = match state.pass_cutoff {
			Some(pass) if !more && state.saved.is_none_or(|saved| pass > saved) => Some(pass),
			_ => None,
		};
		if !more {
			state.pass_cutoff = None;
		}
		if plan.is_empty() {
			if let Some(marker) = marker {
				match self.persistent.persist_sweep(Vec::new(), Some(marker)) {
					Ok(_) => {
						self.checkpoint().saved_through(marker)?;
						state.saved = Some(marker);
					}
					Err(_) if self.persistent.is_shut_down() => {}
					Err(e) => return Err(e),
				}
			}
			return Ok((Progress::Exhausted, 0));
		}

		let accepted = if marker.is_some() || batches.values().any(|batch| !batch.is_empty()) {
			match self.persistent.persist_sweep(batches.into_iter().collect(), marker) {
				Ok(accepted) => accepted,
				Err(_) if self.persistent.is_shut_down() => return Ok((Progress::Exhausted, 0)),
				Err(e) => return Err(e),
			}
		} else {
			Vec::new()
		};
		if let Some(marker) = marker {
			self.checkpoint().saved_through(marker)?;
			state.saved = Some(marker);
		}
		let persisted = accepted.len();

		let accepted_keys: HashSet<&[u8]> = accepted.iter().map(|k| k.as_slice()).collect();
		let mut dropped = 0usize;
		for (kind, persistent_object, (to_persist, to_drop), next) in plan {
			match next {
				Some(key) => state.resume_keys.insert(kind, key),
				None => state.resume_keys.remove(&kind),
			};
			self.refresh_read_tier(kind, persistent_object, &to_persist, &accepted_keys);
			dropped += self.drop_from_commit(kind, to_drop).len();
		}
		if let Some(range) = &self.range {
			range.relieve();
		}

		if persisted > 0 || dropped > 0 {
			debug!(cutoff = cutoff.0, persisted, dropped, more, "flush sweep slice completed");
		}

		let progress = if more {
			Progress::Yielded
		} else {
			Progress::Exhausted
		};
		Ok((progress, dropped as u64))
	}

	#[inline]
	fn list_evictable_kinds(&self) -> Vec<EntryKind> {
		self.commit.list_entry_kinds_by_oldest_pending()
	}

	#[inline]
	fn collect_evictable(
		&self,
		kind: EntryKind,
		cutoff: CommitVersion,
		budget: ByteSize,
		start: Option<&EncodedKey>,
	) -> (EvictablePersist, EvictableDrop, ByteSize, Option<EncodedKey>) {
		if kind.durability() == Durability::Persistent {
			self.commit.collect_evictable_below(kind, cutoff, budget, start)
		} else {
			self.commit.collect_dead_versions_below(kind, cutoff, budget, start)
		}
	}

	#[inline]
	#[instrument(name = "store::multi::flush::refresh_read_tier", level = "debug", skip_all, fields(persist_count = to_persist.len()))]
	fn refresh_read_tier(
		&self,
		table: EntryKind,
		persistent_object: bool,
		to_persist: &[(EncodedKey, CommitVersion, Option<CowVec<u8>>)],
		accepted: &HashSet<&[u8]>,
	) {
		if !persistent_object || (self.point.is_none() && self.range.is_none()) {
			return;
		}
		let mut filled = Vec::new();
		for (key, version, value) in to_persist {
			if accepted.contains(key.as_slice()) {
				if let Some(range) = &self.range {
					range.insert(table, key.clone(), *version, value.clone());
				}
				filled.push((key.clone(), *version, value.clone()));
			}
		}
		if let Some(point) = &self.point {
			point.insert(table, filled);
		}
	}

	#[inline]
	fn drop_from_commit(&self, kind: EntryKind, to_drop: EvictableDrop) -> Vec<EvictedVersion> {
		reifydb_assertions! {
			assert!(
				!to_drop.is_empty(),
				"sweep must only reach drop_from_commit with a non-empty drop set; an empty drop \
				 issues a no-op commit-buffer drop and lets the dropped counter run for zero work \
				 (kind={kind:?})"
			);
		}
		let mut batches: HashMap<EntryKind, Vec<(EncodedKey, CommitVersion)>> = HashMap::new();
		batches.insert(kind, to_drop);
		self.commit.compact(batches)
	}
}

#[cfg(all(test, feature = "sqlite", not(target_arch = "wasm32")))]
mod tests;
