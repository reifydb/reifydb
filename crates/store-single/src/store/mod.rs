// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap},
	ops::{Bound, Deref},
	sync::{
		Arc,
		atomic::{AtomicU64, AtomicUsize, Ordering},
	},
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::{delta::Delta, interface::store::SingleVersionRow, metrics::collect::MetricsCollector};
use reifydb_runtime::{
	actor::{
		mailbox::ActorRef,
		system::{ActorSpawner, ActorSystem},
	},
	context::{clock::Clock, transaction::TransactionContext},
	shutdown::Shutdown,
	sync::mutex::Mutex,
};
use reifydb_value::{count::Count, error::ValueError, reifydb_assertions, util::cowvec::CowVec};
use reifydb_wal::lsn::Lsn;
use tracing::instrument;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::flush::actor::{FlushActor, Flusher};
use crate::{
	SingleVersionBatch, SingleVersionCommit, SingleVersionGet, SingleVersionRange, SingleVersionRangeRev,
	SingleVersionStore,
	config::{CommitBufferConfig, SingleStoreConfig},
	flush::actor::FlushMessage,
	tier::{
		RangeBatch, RangeCursor, TierStorage,
		commit::buffer::{SingleCommitBufferTier, SingleCommitMetrics},
		persistent::{SinglePageCacheMetrics, SinglePersistentTier},
	},
};

pub type DirtyMap = HashMap<EncodedKey, Option<CowVec<u8>>>;

const MIN_SCAN_PAGE: u64 = 64;
const MAX_SCAN_PAGE: u64 = 4096;

#[derive(Clone, Copy)]
enum Direction {
	Forward,
	Reverse,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SinglePersistentProbeMetrics {
	pub persistent_probes: Count,
	pub persistent_absent: Count,
}

#[derive(Clone)]
pub struct StandardSingleStore(Arc<StandardSingleStoreInner>);

pub struct SingleCommitGuard(Arc<AtomicUsize>);

impl Drop for SingleCommitGuard {
	fn drop(&mut self) {
		self.0.fetch_sub(1, Ordering::SeqCst);
	}
}

pub struct StandardSingleStoreInner {
	pub(crate) commit: Option<SingleCommitBufferTier>,
	pub(crate) persistent: Option<SinglePersistentTier>,
	#[allow(dead_code)]
	pub(crate) flush_actor: Option<ActorRef<FlushMessage>>,
	#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
	pub(crate) flusher: Option<Arc<Flusher>>,
	pub(crate) dirty: Arc<Mutex<DirtyMap>>,
	pub(crate) through: Arc<Mutex<Option<Lsn>>>,
	pub(crate) in_flight: Arc<AtomicUsize>,
	pub(crate) persistent_probes: AtomicU64,
	pub(crate) persistent_absent: AtomicU64,
	pub(crate) tombstone_evictions: Arc<AtomicU64>,
	_spawner: ActorSpawner,
}

impl StandardSingleStore {
	#[instrument(name = "store::single::new", level = "debug", skip(config), fields(
		has_buffer = config.commit.is_some(),
		has_persistent = config.persistent.is_some(),
	))]
	pub fn new(config: SingleStoreConfig) -> Result<Self, ValueError> {
		let commit = config.commit.map(|c| c.storage);
		let spawner = config.spawner.clone();
		let dirty: Arc<Mutex<DirtyMap>> = Arc::new(Mutex::new(HashMap::new()));
		let through: Arc<Mutex<Option<Lsn>>> = Arc::new(Mutex::new(None));
		let in_flight = Arc::new(AtomicUsize::new(0));
		let tombstone_evictions = Arc::new(AtomicU64::new(0));

		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		let (persistent, flush_actor, flusher) = {
			let persistent_cfg = config.persistent.clone();
			let persistent = persistent_cfg.as_ref().map(|c| c.storage.clone());
			let flusher = match (persistent.as_ref(), persistent_cfg.as_ref()) {
				(Some(p), Some(cfg)) => Some((
					Arc::new(Flusher::new(
						Arc::clone(&dirty),
						Arc::clone(&through),
						Arc::clone(&in_flight),
						p.clone(),
						commit.clone(),
						Arc::clone(&tombstone_evictions),
						Arc::clone(&cfg.checkpoint),
					)),
					cfg.flush_interval,
				)),
				_ => None,
			};
			let flush_actor = flusher
				.as_ref()
				.map(|(flusher, interval)| FlushActor::spawn(&spawner, Arc::clone(flusher), *interval));
			(persistent, flush_actor, flusher.map(|(flusher, _)| flusher))
		};

		#[cfg(not(all(feature = "sqlite", not(target_arch = "wasm32"))))]
		let (persistent, flush_actor): (Option<SinglePersistentTier>, Option<ActorRef<FlushMessage>>) = {
			let _ = config.persistent;
			(None, None)
		};

		Ok(Self(Arc::new(StandardSingleStoreInner {
			commit,
			persistent,
			flush_actor,
			#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
			flusher,
			dirty,
			through,
			in_flight,
			persistent_probes: AtomicU64::new(0),
			persistent_absent: AtomicU64::new(0),
			tombstone_evictions,
			_spawner: spawner,
		})))
	}

	pub fn commit_logged(&self, deltas: CowVec<Delta>, lsn: Lsn) -> Result<(), ValueError> {
		let entries = self.entries_from_deltas(&deltas);
		self.apply_to_tiers(entries, Some(lsn))
	}

	pub fn begin_commit(&self) -> SingleCommitGuard {
		self.in_flight.fetch_add(1, Ordering::SeqCst);
		SingleCommitGuard(Arc::clone(&self.in_flight))
	}

	pub fn saved_lsn(&self) -> Result<Option<Lsn>, ValueError> {
		match &self.persistent {
			Some(persistent) => persistent.saved_lsn(),
			None => Ok(None),
		}
	}

	pub fn commit(&self) -> Option<&SingleCommitBufferTier> {
		self.commit.as_ref()
	}

	pub fn persistent(&self) -> Option<&SinglePersistentTier> {
		self.persistent.as_ref()
	}

	pub fn commit_metrics(&self) -> Option<SingleCommitMetrics> {
		self.commit.as_ref().map(SingleCommitBufferTier::metrics)
	}

	pub fn persistent_page_cache_metrics(&self) -> Option<SinglePageCacheMetrics> {
		self.persistent.as_ref().map(SinglePersistentTier::page_cache_metrics)
	}

	pub fn persistent_probe_metrics(&self) -> Option<SinglePersistentProbeMetrics> {
		self.persistent.as_ref().map(|_| SinglePersistentProbeMetrics {
			persistent_probes: Count::new(self.persistent_probes.load(Ordering::Relaxed)),
			persistent_absent: Count::new(self.persistent_absent.load(Ordering::Relaxed)),
		})
	}

	pub fn metrics_collectors(&self) -> Vec<Arc<dyn MetricsCollector>> {
		let mut reporters: Vec<Arc<dyn MetricsCollector>> = Vec::new();
		if let Some(buffer) = self.commit.as_ref() {
			reporters.push(Arc::new(buffer.clone()));
		}
		reporters
	}

	pub fn flush_pending_blocking(&self) -> bool {
		#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
		if let Some(flusher) = self.flusher.as_ref() {
			flusher.drain();
			return true;
		}
		self.persistent.is_none()
	}
}

impl Deref for StandardSingleStore {
	type Target = StandardSingleStoreInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Shutdown for StandardSingleStore {
	fn shutdown(&self) -> Result<(), ValueError> {
		match self.persistent.as_ref() {
			Some(persistent) => persistent.shutdown(),
			None => Ok(()),
		}
	}
}

impl StandardSingleStore {
	pub fn testing_memory() -> Self {
		let clock = Clock::testing();
		let actor_system = ActorSystem::testing(clock.clone());
		let spawner = actor_system.spawner();
		Self::new(SingleStoreConfig {
			commit: Some(CommitBufferConfig {
				storage: SingleCommitBufferTier::memory(),
			}),
			persistent: None,
			spawner,
			clock,
		})
		.unwrap()
	}
}

impl SingleVersionGet for StandardSingleStore {
	#[instrument(name = "store::single::get", level = "trace", skip(self, ctx, keys), fields(keys = keys.len()))]
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError> {
		let mut rows = Vec::with_capacity(keys.len());
		let mut misses = Vec::new();
		let mut buffered = match &self.commit {
			Some(buffer) => {
				let key_slices: Vec<&[u8]> = keys.iter().map(|key| key.as_ref()).collect();
				buffer.get_with_tombstone(ctx, &key_slices)?
			}
			None => vec![None; keys.len()],
		};
		for (index, key) in keys.iter().enumerate() {
			rows.push(match buffered[index].take() {
				Some(value) => value.map(|value| SingleVersionRow {
					key: key.clone(),
					bytes: EncodedBytes(value),
				}),
				None => {
					misses.push(index);
					None
				}
			});
		}

		if let Some(persistent) = &self.persistent
			&& !misses.is_empty()
		{
			let probed: Vec<&[u8]> = misses.iter().map(|&index| keys[index].as_ref()).collect();
			self.persistent_probes.fetch_add(misses.len() as u64, Ordering::Relaxed);
			for (index, value) in misses.into_iter().zip(persistent.get(ctx, &probed)?) {
				match value {
					Some(value) => {
						rows[index] = Some(SingleVersionRow {
							key: keys[index].clone(),
							bytes: EncodedBytes(value),
						});
					}
					None => {
						self.persistent_absent.fetch_add(1, Ordering::Relaxed);
					}
				}
			}
		}

		Ok(rows)
	}
}

impl SingleVersionCommit for StandardSingleStore {
	#[instrument(name = "store::single::commit", level = "debug", skip(self, deltas), fields(delta_count = deltas.len()))]
	fn commit(&mut self, deltas: CowVec<Delta>) -> Result<(), ValueError> {
		let entries = self.entries_from_deltas(&deltas);
		self.apply_to_tiers(entries, None)
	}
}

impl StandardSingleStore {
	#[inline]
	fn entries_from_deltas(&self, deltas: &CowVec<Delta>) -> Vec<(EncodedKey, Option<CowVec<u8>>)> {
		deltas.iter()
			.map(|delta| match delta {
				Delta::Set {
					key,
					bytes,
					..
				} => (key.encode(), Some(CowVec::new(bytes.as_ref().to_vec()))),
				Delta::Remove {
					key,
					..
				} => (key.encode(), None),
			})
			.collect()
	}

	#[inline]
	fn apply_to_tiers(
		&self,
		entries: Vec<(EncodedKey, Option<CowVec<u8>>)>,
		lsn: Option<Lsn>,
	) -> Result<(), ValueError> {
		if let Some(buffer) = &self.commit {
			if self.persistent.is_none() {
				return buffer.set_without_tombstones(entries);
			}
			let mut dirty = self.dirty.lock();
			buffer.set(entries.clone())?;
			for (key, value) in entries {
				dirty.insert(key, value);
			}
			if lsn.is_some() {
				*self.through.lock() = lsn;
			}
		}

		Ok(())
	}
}

impl SingleVersionRange for StandardSingleStore {
	#[instrument(name = "store::single::range_batch", level = "trace", skip(self, ctx), fields(batch_size = batch_size))]
	fn range_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError> {
		Ok(Self::materialize_batch(self.merge_tiers(ctx, &range, batch_size, Direction::Forward)?, batch_size))
	}
}

impl StandardSingleStore {
	fn merge_tiers(
		&self,
		ctx: &TransactionContext,
		range: &EncodedKeyRange,
		batch_size: u64,
		direction: Direction,
	) -> Result<BTreeMap<EncodedKey, Option<CowVec<u8>>>, ValueError> {
		loop {
			let evictions = self.tombstone_evictions.load(Ordering::SeqCst);
			let entries = self.merge_tiers_once(ctx, range, batch_size, direction)?;
			if self.tombstone_evictions.load(Ordering::SeqCst) == evictions {
				return Ok(entries);
			}
		}
	}

	fn merge_tiers_once(
		&self,
		ctx: &TransactionContext,
		range: &EncodedKeyRange,
		batch_size: u64,
		direction: Direction,
	) -> Result<BTreeMap<EncodedKey, Option<CowVec<u8>>>, ValueError> {
		let (start, end) = make_range_bounds(range);
		let mut entries = BTreeMap::new();
		let mut buffer_cursor = RangeCursor::new();
		let mut persistent_cursor = RangeCursor::new();
		let mut page = batch_size.clamp(MIN_SCAN_PAGE, MAX_SCAN_PAGE) as usize;

		loop {
			match &self.commit {
				Some(buffer) => {
					let batch = read_page(
						ctx,
						buffer,
						&mut buffer_cursor,
						&start,
						&end,
						page,
						direction,
					)?;
					for entry in batch.entries {
						entries.insert(entry.key, entry.value);
					}
				}
				None => buffer_cursor.finish(),
			}
			match &self.persistent {
				Some(persistent) => {
					let batch = read_page(
						ctx,
						persistent,
						&mut persistent_cursor,
						&start,
						&end,
						page,
						direction,
					)?;
					for entry in batch.entries {
						entries.entry(entry.key).or_insert(entry.value);
					}
				}
				None => persistent_cursor.finish(),
			}

			if buffer_cursor.is_exhausted() && persistent_cursor.is_exhausted() {
				return Ok(entries);
			}
			if settled_live(&entries, &buffer_cursor, &persistent_cursor, batch_size, direction)
				>= batch_size
			{
				return Ok(entries);
			}
			page = (page * 2).min(MAX_SCAN_PAGE as usize);
		}
	}

	#[inline]
	fn materialize_batch(
		all_entries: BTreeMap<EncodedKey, Option<CowVec<u8>>>,
		batch_size: u64,
	) -> SingleVersionBatch {
		let items: Vec<SingleVersionRow> = all_entries
			.into_iter()
			.filter_map(|(key_bytes, value)| {
				value.map(|val| SingleVersionRow {
					key: EncodedKey::new(key_bytes),
					bytes: EncodedBytes(val),
				})
			})
			.take(batch_size as usize)
			.collect();

		reifydb_assertions! {
			let count = items.len();
			let cap = batch_size as usize;
			assert!(
				count <= cap,
				"range materialize yielded more rows than the requested batch_size, so the has_more paging flag (items.len() >= batch_size) loses meaning and a consumer sizing buffers to batch_size overflows (items={count} batch_size={cap})"
			);
		}

		let has_more = items.len() >= batch_size as usize;

		SingleVersionBatch {
			items,
			has_more,
		}
	}
}

impl SingleVersionRangeRev for StandardSingleStore {
	#[instrument(name = "store::single::range_rev_batch", level = "trace", skip(self, ctx), fields(batch_size = batch_size))]
	fn range_rev_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError> {
		Ok(Self::materialize_batch_rev(
			self.merge_tiers(ctx, &range, batch_size, Direction::Reverse)?,
			batch_size,
		))
	}
}

impl StandardSingleStore {
	#[inline]
	fn materialize_batch_rev(
		all_entries: BTreeMap<EncodedKey, Option<CowVec<u8>>>,
		batch_size: u64,
	) -> SingleVersionBatch {
		let items: Vec<SingleVersionRow> = all_entries
			.into_iter()
			.rev()
			.filter_map(|(key_bytes, value)| {
				value.map(|val| SingleVersionRow {
					key: EncodedKey::new(key_bytes),
					bytes: EncodedBytes(val),
				})
			})
			.take(batch_size as usize)
			.collect();

		reifydb_assertions! {
			let count = items.len();
			let cap = batch_size as usize;
			assert!(
				count <= cap,
				"reverse range materialize yielded more rows than the requested batch_size, so the has_more paging flag (items.len() >= batch_size) loses meaning and a consumer sizing buffers to batch_size overflows (items={count} batch_size={cap})"
			);
		}

		let has_more = items.len() >= batch_size as usize;

		SingleVersionBatch {
			items,
			has_more,
		}
	}
}

impl SingleVersionStore for StandardSingleStore {}

fn read_page<T: TierStorage>(
	ctx: &TransactionContext,
	tier: &T,
	cursor: &mut RangeCursor,
	start: &Bound<Vec<u8>>,
	end: &Bound<Vec<u8>>,
	page: usize,
	direction: Direction,
) -> Result<RangeBatch, ValueError> {
	if cursor.is_exhausted() {
		return Ok(RangeBatch::empty());
	}
	match direction {
		Direction::Forward => tier.range_next(ctx, cursor, bound_as_ref(start), bound_as_ref(end), page),
		Direction::Reverse => tier.range_rev_next(ctx, cursor, bound_as_ref(start), bound_as_ref(end), page),
	}
}

fn settled_live(
	entries: &BTreeMap<EncodedKey, Option<CowVec<u8>>>,
	buffer_cursor: &RangeCursor,
	persistent_cursor: &RangeCursor,
	batch_size: u64,
	direction: Direction,
) -> u64 {
	let last_keys = [buffer_cursor, persistent_cursor]
		.into_iter()
		.filter(|cursor| !cursor.is_exhausted())
		.filter_map(|cursor| cursor.last_key());
	let wanted = batch_size as usize;
	let live = match direction {
		Direction::Forward => match last_keys.min() {
			Some(last_key) => entries
				.range::<EncodedKey, _>((Bound::Unbounded, Bound::Included(last_key)))
				.filter(|(_, value)| value.is_some())
				.take(wanted)
				.count(),
			None => entries.values().filter(|value| value.is_some()).take(wanted).count(),
		},
		Direction::Reverse => match last_keys.max() {
			Some(last_key) => entries
				.range::<EncodedKey, _>((Bound::Included(last_key), Bound::Unbounded))
				.rev()
				.filter(|(_, value)| value.is_some())
				.take(wanted)
				.count(),
			None => entries.values().rev().filter(|value| value.is_some()).take(wanted).count(),
		},
	};
	live as u64
}

fn bound_as_ref(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
	match bound {
		Bound::Included(v) => Bound::Included(v.as_slice()),
		Bound::Excluded(v) => Bound::Excluded(v.as_slice()),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn make_range_bounds(range: &EncodedKeyRange) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
	let start = match &range.start {
		Bound::Included(key) => Bound::Included(key.as_ref().to_vec()),
		Bound::Excluded(key) => Bound::Excluded(key.as_ref().to_vec()),
		Bound::Unbounded => Bound::Unbounded,
	};

	let end = match &range.end {
		Bound::Included(key) => Bound::Included(key.as_ref().to_vec()),
		Bound::Excluded(key) => Bound::Excluded(key.as_ref().to_vec()),
		Bound::Unbounded => Bound::Unbounded,
	};

	(start, end)
}

#[cfg(all(test, feature = "sqlite", not(target_arch = "wasm32")))]
mod tests;
