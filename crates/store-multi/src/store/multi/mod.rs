// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(test)]
use std::cell::RefCell;
use std::{
	collections::{BTreeMap, HashMap, btree_map::Entry},
	ops::{Bound, RangeBounds},
	sync::{Arc, atomic::Ordering},
	vec,
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	error::diagnostic::internal::internal,
	event::metric::{MultiCommittedEvent, MultiDelete, MultiWrite, PriorSize},
	interface::{
		catalog::storage::StorageId,
		store::{
			EntryKind, MultiVersionBatch, MultiVersionCommit, MultiVersionGet, MultiVersionGetPrevious,
			MultiVersionRow, MultiVersionStore, StorageKey, classify_key_of, classify_range, storage_key,
		},
	},
	key::{
		any::TaggedKey,
		row::{StoragePartitionedRowKey, StorageRowKey},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store::coverage::cursor::Cursor;
use reifydb_store_commit::{
	MultiVersionScope, RangeBatch, RangeCursor, RangeStop, RawEntry, TierBatch, VersionedGetResult,
	store::CommitStore,
};
use reifydb_value::{
	error,
	error::ValueError,
	util::{cowvec::CowVec, hex::display},
};
use tracing::instrument;

use super::StandardMultiStore;
use crate::tier::{
	TierStorage,
	persistent::{MultiPersistentTier, NarrowRangeRequest, PersistentRangeLayout},
	range::{NarrowLayout, ServedChunk, resume_after},
};

const TIER_SCAN_CHUNK_SIZE: usize = 32;

#[cfg(test)]
thread_local! {
	static PASS_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
	static READ_INTERLOCK: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
}

#[cfg(test)]
fn arm_pass_interlock(hook: impl Fn() + 'static) {
	PASS_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
fn pass_interlock() {
	let hook = PASS_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

#[cfg(test)]
fn arm_read_interlock(hook: impl Fn() + 'static) {
	READ_INTERLOCK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
fn read_interlock() {
	let hook = READ_INTERLOCK.with(|slot| slot.borrow_mut().take());
	if let Some(hook) = hook {
		hook();
	}
}

#[derive(Clone, Copy)]
struct ClassifiedKey<'a> {
	key: &'a EncodedKey,
	storage_key: Option<StorageKey>,
}

impl MultiVersionGet for StandardMultiStore {
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		let encoded: Vec<EncodedKey> = keys.iter().map(TaggedKey::encode).collect();
		let found = self.get_versioned(ctx, &encoded, version)?;
		Ok(keys.iter()
			.zip(&encoded)
			.map(|(key, encoded)| match found.get(encoded) {
				Some(VersionedGetResult::Value {
					value,
					version,
				}) => Some(MultiVersionRow {
					key: key.clone(),
					bytes: EncodedBytes(value.clone()),
					version: *version,
				}),
				_ => None,
			})
			.collect())
	}
}

impl MultiVersionCommit for StandardMultiStore {
	#[instrument(name = "store::multi::commit", level = "debug", skip(self, deltas), fields(delta_count = deltas.len(), version = version.0))]
	fn commit(&self, deltas: CowVec<Delta>, version: CommitVersion) -> Result<(), ValueError> {
		let classified = classify_deltas(&deltas);

		self.update_read_cache_on_commit(&classified.batches);

		self.write_batches(version, classified.batches)?;

		self.emit_commit_metrics(classified.writes, classified.deletes, version);

		Ok(())
	}
}

pub struct ClassifiedDeltas {
	pub(crate) writes: Vec<MultiWrite>,
	pub(crate) deletes: Vec<MultiDelete>,
	pub batches: TierBatch,
}

#[inline]
pub fn classify_deltas(deltas: &CowVec<Delta>) -> ClassifiedDeltas {
	let mut writes: Vec<MultiWrite> = Vec::new();
	let mut deletes: Vec<MultiDelete> = Vec::new();
	let mut batches: TierBatch = HashMap::new();

	for delta in deltas.iter() {
		let table = classify_key_of(delta.key());
		let encoded = delta.key().encode();

		match delta {
			Delta::Set {
				bytes,
				pre,
				..
			} => {
				writes.push(MultiWrite {
					key: encoded.clone(),
					value_bytes: bytes.len() as u64,
					pre: match pre {
						SetPre::Absent => PriorSize::Known(None),
						SetPre::Present(prior) => PriorSize::Known(Some(prior.len() as u64)),
						SetPre::Unknown => PriorSize::Unknown,
					},
				});
				batches.entry(table).or_default().push((encoded, Some(bytes.0.clone())));
			}
			Delta::Remove {
				announce,
				..
			} => {
				deletes.push(MultiDelete {
					key: encoded.clone(),
					pre: match announce.pre() {
						Some(prior) => PriorSize::Known(Some(prior.len() as u64)),
						None => PriorSize::Unknown,
					},
				});
				batches.entry(table).or_default().push((encoded, None));
			}
		}
	}

	ClassifiedDeltas {
		writes,
		deletes,
		batches,
	}
}

impl StandardMultiStore {
	pub fn get_versioned(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
		version: CommitVersion,
	) -> Result<HashMap<EncodedKey, VersionedGetResult>, ValueError> {
		#[cfg(feature = "testing")]
		{
			let hooks = self.testing_hooks.read().clone();
			if let Some(hooks) = hooks {
				hooks.before_get(keys, version)?;
			}
		}
		let mut by_table: HashMap<EntryKind, Vec<ClassifiedKey<'_>>> = HashMap::new();
		for key in keys {
			let (table, storage_key) = storage_key(key);
			by_table.entry(table).or_default().push(ClassifiedKey {
				key,
				storage_key,
			});
		}

		let mut out: HashMap<EncodedKey, VersionedGetResult> = HashMap::new();
		for (table, table_keys) in by_table {
			let (commit_results, read_aligned, persistent_aligned) =
				self.probe_tiers(ctx, table, &table_keys, version)?;
			for (i, routed) in table_keys.iter().enumerate() {
				let resolved = match &commit_results[i] {
					VersionedGetResult::NotFound => match &read_aligned[i] {
						VersionedGetResult::NotFound => &persistent_aligned[i],
						found => found,
					},
					found => found,
				};
				out.insert(routed.key.clone(), resolved.clone());
			}
		}

		Ok(out)
	}

	#[inline]
	fn probe_tiers(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		table_keys: &[ClassifiedKey<'_>],
		version: CommitVersion,
	) -> Result<(Vec<VersionedGetResult>, Vec<VersionedGetResult>, Vec<VersionedGetResult>), ValueError> {
		let key_slices: Vec<&[u8]> = table_keys.iter().map(|routed| routed.key.as_ref()).collect();

		let commit_results = self.probe_commit_batch(ctx, table, &key_slices, version)?;
		let (read_aligned, persistent_aligned) = self.resolve_misses_through_read_and_persistent(
			ctx,
			table,
			table_keys,
			&key_slices,
			&commit_results,
			version,
		)?;

		Ok((commit_results, read_aligned, persistent_aligned))
	}

	#[inline]
	fn probe_commit_batch(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		key_slices: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		TierStorage::get(&self.commit, ctx, table, key_slices, version)
	}

	#[inline]
	fn resolve_misses_through_read_and_persistent(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		table_keys: &[ClassifiedKey<'_>],
		key_slices: &[&[u8]],
		commit_results: &[VersionedGetResult],
		version: CommitVersion,
	) -> Result<(Vec<VersionedGetResult>, Vec<VersionedGetResult>), ValueError> {
		let mut read_aligned = vec![VersionedGetResult::NotFound; key_slices.len()];
		let mut persistent_idx: Vec<usize> = Vec::new();
		let mut persistent_slices: Vec<&[u8]> = Vec::new();
		for (i, result) in commit_results.iter().enumerate() {
			if !matches!(result, VersionedGetResult::NotFound) {
				continue;
			}
			let read_hit = self
				.point
				.as_ref()
				.map(|c| c.get(table, table_keys[i].storage_key, table_keys[i].key, version))
				.unwrap_or(VersionedGetResult::NotFound);
			match read_hit {
				VersionedGetResult::Value {
					value,
					version: v,
				} => {
					read_aligned[i] = VersionedGetResult::Value {
						value,
						version: v,
					};
				}
				VersionedGetResult::Tombstone => {
					read_aligned[i] = VersionedGetResult::Tombstone;
				}
				VersionedGetResult::NotFound => {
					let maybe = match &self.persistent {
						Some(persistent) => {
							persistent.filter().may_contain((table, table_keys[i].key))
						}
						None => false,
					};
					if maybe {
						persistent_idx.push(i);
						persistent_slices.push(key_slices[i]);
					}
				}
			}
		}

		let mut persistent_aligned = vec![VersionedGetResult::NotFound; key_slices.len()];
		let mut filled = Vec::new();
		if !persistent_slices.is_empty()
			&& let Some(persistent) = &self.persistent
		{
			self.persistent_probes.fetch_add(persistent_slices.len() as u64, Ordering::Relaxed);
			let persistent_results = persistent.get(ctx, table, &persistent_slices, version)?;
			for (slot, result) in persistent_idx.into_iter().zip(persistent_results) {
				if matches!(result, VersionedGetResult::NotFound) {
					self.persistent_absent.fetch_add(1, Ordering::Relaxed);
				}
				if let VersionedGetResult::Value {
					value,
					version: v,
				} = &result && self.point.is_some()
				{
					filled.push((table_keys[slot].key.clone(), *v, Some(value.clone())));
				}
				persistent_aligned[slot] = result;
			}
		}
		if let Some(point) = &self.point
			&& !filled.is_empty()
		{
			point.insert(table, filled);
		}

		Ok((read_aligned, persistent_aligned))
	}

	#[inline]
	fn update_read_cache_on_commit(&self, batches: &TierBatch) {
		if self.point.is_none() && self.range.is_none() {
			return;
		}
		for (table, entries) in batches.iter() {
			if let Some(range) = &self.range {
				for (key, _) in entries {
					range.invalidate(*table, key);
				}
			}
			if let Some(point) = &self.point {
				let keys: Vec<EncodedKey> = entries.iter().map(|(key, _)| key.clone()).collect();
				point.invalidate(*table, &keys);
			}
		}
	}

	#[inline]
	fn write_batches(&self, version: CommitVersion, batches: TierBatch) -> Result<(), ValueError> {
		self.commit.set(version, batches);
		Ok(())
	}

	#[inline]
	fn emit_commit_metrics(&self, writes: Vec<MultiWrite>, deletes: Vec<MultiDelete>, version: CommitVersion) {
		if writes.is_empty() && deletes.is_empty() {
			return;
		}
		self.event_bus.emit(MultiCommittedEvent::new(writes, deletes, version));
	}
}

#[derive(Debug, Clone, Default)]
pub struct MultiVersionRangeCursor {
	pub commit: RangeCursor,

	pub persistent: RangeCursor,

	pub exhausted: bool,

	persistent_recheck_spent: bool,

	materialize: bool,
}

impl MultiVersionRangeCursor {
	pub fn new() -> Self {
		Self {
			materialize: true,
			..Default::default()
		}
	}

	pub fn cold() -> Self {
		Self {
			materialize: false,
			..Default::default()
		}
	}

	pub fn is_exhausted(&self) -> bool {
		self.exhausted
	}
}

pub struct TierScanQuery<'a> {
	pub table: EntryKind,
	pub start: &'a [u8],
	pub end: &'a [u8],
	pub scope: MultiVersionScope,
	pub range: &'a EncodedKeyRange,
}

pub fn scan_tier_chunk<S: TierStorage>(
	ctx: &TransactionContext,
	storage: &S,
	cursor: &mut RangeCursor,
	scan: &TierScanQuery,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
) -> Result<(), ValueError> {
	let batch = storage.range_next(
		ctx,
		scan.table,
		cursor,
		Bound::Included(scan.start),
		Bound::Included(scan.end),
		scan.scope,
		TIER_SCAN_CHUNK_SIZE,
	)?;
	merge_tier_batch(batch, scan.range, collected)
}

pub fn scan_tier_chunk_rev<S: TierStorage>(
	ctx: &TransactionContext,
	storage: &S,
	cursor: &mut RangeCursor,
	scan: &TierScanQuery,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
) -> Result<(), ValueError> {
	let batch = storage.range_rev_next(
		ctx,
		scan.table,
		cursor,
		Bound::Included(scan.start),
		Bound::Included(scan.end),
		scan.scope,
		TIER_SCAN_CHUNK_SIZE,
	)?;
	merge_tier_batch(batch, scan.range, collected)
}

#[inline]
fn merge_tier_batch(
	batch: RangeBatch,
	range: &EncodedKeyRange,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
) -> Result<(), ValueError> {
	for entry in batch.entries {
		if !range.contains(&entry.key) {
			continue;
		}

		match collected.entry(entry.key) {
			Entry::Vacant(slot) => {
				slot.insert((entry.version, entry.value));
			}
			Entry::Occupied(mut slot) => {
				if entry.version > slot.get().0 {
					slot.insert((entry.version, entry.value));
				}
			}
		}
	}

	Ok(())
}

#[inline]
fn decode_range_rows(
	collected: BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
) -> Result<Vec<MultiVersionRow<TaggedKey>>, ValueError> {
	let mut items = Vec::with_capacity(collected.len());
	for (key, (version, value)) in collected {
		let Some(bytes) = value else {
			continue;
		};
		let key = TaggedKey::decode(&key).ok_or_else(|| {
			error!(internal(format!("a stored key names no live kind: {}", display(key.as_ref()))))
		})?;
		items.push(MultiVersionRow {
			key,
			bytes: EncodedBytes(bytes),
			version,
		});
	}
	Ok(items)
}

#[inline]
pub fn collected_to_batch(
	collected: BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
	has_more: bool,
) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
	Ok(MultiVersionBatch {
		items: decode_range_rows(collected)?,
		has_more,
	})
}

#[inline]
fn step_all_tiers(
	ctx: &TransactionContext,
	buffer: Option<&CommitStore>,
	buffer_cursor: &mut RangeCursor,
	persistent: Option<&MultiPersistentTier>,
	persistent_cursor: &mut RangeCursor,
	scan: &TierScanQuery,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
) -> Result<(), ValueError> {
	if let Some(s) = buffer
		&& !buffer_cursor.is_exhausted()
	{
		scan_tier_chunk(ctx, s, buffer_cursor, scan, collected)?;
	}
	if let Some(s) = persistent
		&& !persistent_cursor.is_exhausted()
	{
		scan_tier_chunk(ctx, s, persistent_cursor, scan, collected)?;
	}
	Ok(())
}

pub fn scan_tiers_latest(
	ctx: &TransactionContext,
	buffer: Option<&CommitStore>,
	persistent: Option<&MultiPersistentTier>,
	range: EncodedKeyRange,
	scope: MultiVersionScope,
	max_keys: usize,
) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
	let table = classify_key_range(&range);
	let (start, end) = make_range_bounds(&range);
	let scan = TierScanQuery {
		table,
		start: &start,
		end: &end,
		scope,
		range: &range,
	};

	let mut collected: BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)> = BTreeMap::new();
	let mut buffer_cursor = if buffer.is_none() {
		RangeCursor::start_exhausted()
	} else {
		RangeCursor::new()
	};
	let mut persistent_cursor = if persistent.is_none() {
		RangeCursor::start_exhausted()
	} else {
		RangeCursor::new()
	};
	let mut exhausted = false;

	while collected.len() < max_keys {
		step_all_tiers(
			ctx,
			buffer,
			&mut buffer_cursor,
			persistent,
			&mut persistent_cursor,
			&scan,
			&mut collected,
		)?;
		if buffer_cursor.is_exhausted() && persistent_cursor.is_exhausted() {
			exhausted = true;
			break;
		}
	}

	collected_to_batch(collected, !exhausted)
}

impl StandardMultiStore {
	pub fn range_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut MultiVersionRangeCursor,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: u64,
	) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
		if cursor.exhausted {
			return Ok(MultiVersionBatch {
				items: Vec::new(),
				has_more: false,
			});
		}

		mark_unconfigured_exhausted(self, cursor);

		let table = classify_key_range(&range);
		let (start, end) = make_range_bounds(&range);
		let batch_size = batch_size as usize;
		let scan = TierScanQuery {
			table,
			start: &start,
			end: &end,
			scope,
			range: &range,
		};

		let mut collected: BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)> = BTreeMap::new();

		loop {
			if !cursor.commit.is_exhausted() {
				scan_tier_chunk(ctx, &self.commit, &mut cursor.commit, &scan, &mut collected)?;
			}

			if self.persistent.is_some() && !cursor.persistent.is_exhausted() {
				self.step_persistent_cached(ctx, &scan, cursor, &mut collected, false)?;
			}

			apply_forward_horizon(cursor, &mut collected, self.persistent.is_some());

			#[cfg(test)]
			pass_interlock();

			if cursor.commit.is_exhausted() && cursor.persistent.is_exhausted() {
				if reread_persistent_absent_before_its_table(cursor) {
					continue;
				}
				cursor.exhausted = true;
				break;
			}

			if collected.len() >= batch_size {
				break;
			}
		}

		let items = decode_range_rows(collected)?;

		let has_more = !cursor.exhausted;

		Ok(MultiVersionBatch {
			items,
			has_more,
		})
	}

	pub fn range(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeIter {
		MultiVersionRangeIter {
			store: self.clone(),
			ctx: ctx.clone(),
			cursor: MultiVersionRangeCursor::new(),
			range,
			scope,
			batch_size,
			current_batch: Vec::new().into_iter(),
		}
	}

	pub fn range_persistence(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeIter {
		MultiVersionRangeIter {
			store: self.clone(),
			ctx: ctx.clone(),
			cursor: MultiVersionRangeCursor::cold(),
			range,
			scope,
			batch_size,
			current_batch: Vec::new().into_iter(),
		}
	}

	pub fn range_rev(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeRevIter {
		MultiVersionRangeRevIter {
			store: self.clone(),
			ctx: ctx.clone(),
			cursor: MultiVersionRangeCursor::new(),
			range,
			scope,
			batch_size,
			current_batch: Vec::new().into_iter(),
		}
	}

	pub fn range_rev_persistence(
		&self,
		ctx: &Arc<TransactionContext>,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRangeRevIter {
		MultiVersionRangeRevIter {
			store: self.clone(),
			ctx: ctx.clone(),
			cursor: MultiVersionRangeCursor::cold(),
			range,
			scope,
			batch_size,
			current_batch: Vec::new().into_iter(),
		}
	}

	fn range_rev_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut MultiVersionRangeCursor,
		range: EncodedKeyRange,
		scope: MultiVersionScope,
		batch_size: u64,
	) -> Result<MultiVersionBatch<TaggedKey>, ValueError> {
		if cursor.exhausted {
			return Ok(MultiVersionBatch {
				items: Vec::new(),
				has_more: false,
			});
		}

		mark_unconfigured_exhausted(self, cursor);

		let table = classify_key_range(&range);
		let (start, end) = make_range_bounds(&range);
		let batch_size = batch_size as usize;
		let scan = TierScanQuery {
			table,
			start: &start,
			end: &end,
			scope,
			range: &range,
		};

		let mut collected: BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)> = BTreeMap::new();

		loop {
			if !cursor.commit.is_exhausted() {
				scan_tier_chunk_rev(ctx, &self.commit, &mut cursor.commit, &scan, &mut collected)?;
			}

			if self.persistent.is_some() && !cursor.persistent.is_exhausted() {
				self.step_persistent_cached(ctx, &scan, cursor, &mut collected, true)?;
			}

			apply_reverse_horizon(cursor, &mut collected, self.persistent.is_some());

			#[cfg(test)]
			pass_interlock();

			if cursor.commit.is_exhausted() && cursor.persistent.is_exhausted() {
				if reread_persistent_absent_before_its_table(cursor) {
					continue;
				}
				cursor.exhausted = true;
				break;
			}

			if collected.len() >= batch_size {
				break;
			}
		}

		let mut items = decode_range_rows(collected)?;
		items.reverse();

		let has_more = !cursor.exhausted;

		Ok(MultiVersionBatch {
			items,
			has_more,
		})
	}

	fn step_persistent_cached(
		&self,
		ctx: &TransactionContext,
		scan: &TierScanQuery,
		cursor: &mut MultiVersionRangeCursor,
		collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
		descending: bool,
	) -> Result<(), ValueError> {
		let Some(persistent) = &self.persistent else {
			return Ok(());
		};

		match self.serve_from_read_cache(scan, cursor, collected, descending) {
			Some(served) => served?,
			None => self.scan_persistent_chunk(ctx, persistent, scan, cursor, collected, descending)?,
		}

		Ok(())
	}

	#[inline]
	fn serve_from_read_cache(
		&self,
		scan: &TierScanQuery,
		cursor: &mut MultiVersionRangeCursor,
		collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
		descending: bool,
	) -> Option<Result<(), ValueError>> {
		let (Some(range), true) = (&self.range, scan.table.caches_ranges()) else {
			return None;
		};
		match range.serve_persistent_chunk(
			scan.table,
			&mut cursor.persistent,
			scan.start,
			scan.end,
			scan.scope,
			TIER_SCAN_CHUNK_SIZE,
			descending,
		) {
			ServedChunk::Served(batch) => Some(merge_tier_batch(batch, scan.range, collected)),
			ServedChunk::Gap => None,
		}
	}

	#[inline]
	fn scan_persistent_chunk(
		&self,
		ctx: &TransactionContext,
		persistent: &MultiPersistentTier,
		scan: &TierScanQuery,
		cursor: &mut MultiVersionRangeCursor,
		collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
		descending: bool,
	) -> Result<(), ValueError> {
		let resumed_at = cursor.persistent.last_key().cloned();
		let head_token = self.range.as_ref().map(|range| range.head_token());
		let retractions = self.range.as_ref().map(|range| range.retractions());
		let batch = if descending {
			persistent.range_rev_next(
				ctx,
				scan.table,
				&mut cursor.persistent,
				Bound::Included(scan.start),
				Bound::Included(scan.end),
				scan.scope,
				TIER_SCAN_CHUNK_SIZE,
			)?
		} else {
			persistent.range_next(
				ctx,
				scan.table,
				&mut cursor.persistent,
				Bound::Included(scan.start),
				Bound::Included(scan.end),
				scan.scope,
				TIER_SCAN_CHUNK_SIZE,
			)?
		};
		#[cfg(test)]
		read_interlock();
		if !descending && cursor.materialize {
			self.materialize_scanned_chunk(
				persistent,
				scan,
				resumed_at.as_ref(),
				head_token,
				retractions,
				&cursor.persistent,
				&batch,
			)?;
		}
		merge_tier_batch(batch, scan.range, collected)
	}

	#[inline]
	#[allow(clippy::too_many_arguments)]
	fn materialize_scanned_chunk(
		&self,
		persistent: &MultiPersistentTier,
		scan: &TierScanQuery,
		resumed_at: Option<&EncodedKey>,
		head_token: Option<u64>,
		retractions: Option<u64>,
		cursor: &RangeCursor,
		batch: &RangeBatch,
	) -> Result<(), ValueError> {
		let (Some(range), Some(head_token), Some(retractions), true) =
			(&self.range, head_token, retractions, scan.table.caches_ranges())
		else {
			return Ok(());
		};
		let MultiVersionScope::AsOf {
			read: at,
		} = scan.scope
		else {
			return Ok(());
		};
		if at < persistent.persisted_high_water()? {
			return Ok(());
		}
		let range_start = EncodedKey::new(scan.start);
		let lo = match resumed_at {
			Some(last) => match resume_after::<StorageRowKey>(scan.table, last) {
				Some(next) => next.max(range_start),
				None => return Ok(()),
			},
			None => range_start,
		};
		let through = match (cursor.scanned_to_end(), cursor.is_exhausted(), cursor.last_key()) {
			(true, _, _) => EncodedKey::new(scan.end),
			(false, true, _) => return Ok(()),
			(false, false, Some(last)) => last.clone(),
			(false, false, None) => return Ok(()),
		};
		range.materialize_scanned_chunk(scan.table, &lo, &through, &batch.entries, head_token, retractions);
		Ok(())
	}
}

fn reread_persistent_absent_before_its_table(cursor: &mut MultiVersionRangeCursor) -> bool {
	if cursor.persistent_recheck_spent || cursor.persistent.stop() != Some(&RangeStop::AbsentTable) {
		return false;
	}
	cursor.persistent_recheck_spent = true;
	cursor.persistent.reopen();
	true
}

fn mark_unconfigured_exhausted(store: &StandardMultiStore, cursor: &mut MultiVersionRangeCursor) {
	if store.persistent.is_none() {
		cursor.persistent.finish();
	}
}

fn apply_forward_horizon(
	cursor: &mut MultiVersionRangeCursor,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
	persistent_configured: bool,
) {
	let horizon = forward_horizon(cursor);
	if let Some(h) = horizon {
		collected.retain(|k, _| k.as_slice() <= h.as_slice());
		rewind_over_advanced_forward(cursor, &h);
		if persistent_configured {
			rewind_finished_persistent(cursor, &h);
		}
	}
}

fn apply_reverse_horizon(
	cursor: &mut MultiVersionRangeCursor,
	collected: &mut BTreeMap<EncodedKey, (CommitVersion, Option<CowVec<u8>>)>,
	persistent_configured: bool,
) {
	let horizon = reverse_horizon(cursor);
	if let Some(h) = horizon {
		collected.retain(|k, _| k.as_slice() >= h.as_slice());
		rewind_over_advanced_reverse(cursor, &h);
		if persistent_configured {
			rewind_finished_persistent(cursor, &h);
		}
	}
}

fn rewind_finished_persistent(cursor: &mut MultiVersionRangeCursor, horizon: &EncodedKey) {
	if cursor.persistent.is_exhausted() && !cursor.commit.is_exhausted() {
		cursor.persistent.resume(horizon.clone());
	}
}

fn forward_horizon(cursor: &MultiVersionRangeCursor) -> Option<EncodedKey> {
	let mut horizon: Option<EncodedKey> = None;
	for tier in [&cursor.commit, &cursor.persistent] {
		if tier.is_exhausted() {
			continue;
		}
		let last = match tier.last_key() {
			Some(k) => k.clone(),

			None => return None,
		};
		horizon = Some(match horizon {
			None => last,
			Some(prev) => {
				if last.as_slice() < prev.as_slice() {
					last
				} else {
					prev
				}
			}
		});
	}
	horizon
}

fn reverse_horizon(cursor: &MultiVersionRangeCursor) -> Option<EncodedKey> {
	let mut horizon: Option<EncodedKey> = None;
	for tier in [&cursor.commit, &cursor.persistent] {
		if tier.is_exhausted() {
			continue;
		}
		let last = match tier.last_key() {
			Some(k) => k.clone(),
			None => return None,
		};
		horizon = Some(match horizon {
			None => last,
			Some(prev) => {
				if last.as_slice() > prev.as_slice() {
					last
				} else {
					prev
				}
			}
		});
	}
	horizon
}

fn rewind_over_advanced_forward(cursor: &mut MultiVersionRangeCursor, horizon: &EncodedKey) {
	for tier in [&mut cursor.commit, &mut cursor.persistent] {
		if let Some(last) = tier.last_key()
			&& last.as_slice() > horizon.as_slice()
		{
			tier.resume(horizon.clone());
		}
	}
}

fn rewind_over_advanced_reverse(cursor: &mut MultiVersionRangeCursor, horizon: &EncodedKey) {
	for tier in [&mut cursor.commit, &mut cursor.persistent] {
		if let Some(last) = tier.last_key()
			&& last.as_slice() < horizon.as_slice()
		{
			tier.resume(horizon.clone());
		}
	}
}

impl MultiVersionGetPrevious for StandardMultiStore {
	fn get_previous(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		before_version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		if keys.is_empty() || before_version.0 == 0 {
			return Ok(keys.iter().map(|_| None).collect());
		}
		let encoded: Vec<EncodedKey> = keys.iter().map(TaggedKey::encode).collect();
		let found = self.get_versioned(ctx, &encoded, CommitVersion(before_version.0 - 1))?;
		Ok(keys.iter()
			.zip(&encoded)
			.map(|(key, encoded)| match found.get(encoded) {
				Some(VersionedGetResult::Value {
					value,
					version,
				}) => Some(MultiVersionRow {
					key: key.clone(),
					bytes: EncodedBytes(value.clone()),
					version: *version,
				}),
				_ => None,
			})
			.collect())
	}
}

impl MultiVersionStore for StandardMultiStore {}

pub struct MultiVersionRangeIter {
	store: StandardMultiStore,
	ctx: Arc<TransactionContext>,
	cursor: MultiVersionRangeCursor,
	range: EncodedKeyRange,
	scope: MultiVersionScope,
	batch_size: usize,
	current_batch: vec::IntoIter<MultiVersionRow<TaggedKey>>,
}

impl Iterator for MultiVersionRangeIter {
	type Item = Result<MultiVersionRow<TaggedKey>, ValueError>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			if let Some(item) = self.current_batch.next() {
				return Some(Ok(item));
			}
			if self.cursor.exhausted {
				return None;
			}
			match self.store.range_next(
				&self.ctx,
				&mut self.cursor,
				self.range.clone(),
				self.scope,
				self.batch_size as u64,
			) {
				Ok(batch) => self.current_batch = batch.items.into_iter(),
				Err(e) => return Some(Err(e)),
			}
		}
	}
}

pub struct NarrowRangeIter<L: PersistentRangeLayout> {
	store: StandardMultiStore,
	ctx: Arc<TransactionContext>,
	cursor: NarrowRangeCursor<L>,
	storage: StorageId,
	start: Bound<L>,
	end: Bound<L>,
	scope: MultiVersionScope,
	batch_size: usize,
	current_batch: vec::IntoIter<MultiVersionRow<L>>,
}

pub type MultiVersionRowRangeIter = NarrowRangeIter<StorageRowKey>;

pub type MultiVersionPartitionedRowRangeIter = NarrowRangeIter<StoragePartitionedRowKey>;

impl<L: PersistentRangeLayout> Iterator for NarrowRangeIter<L> {
	type Item = Result<MultiVersionRow<L>, ValueError>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			if let Some(item) = self.current_batch.next() {
				return Some(Ok(item));
			}
			if self.cursor.exhausted {
				return None;
			}
			match self.store.range_next_narrow(
				&self.ctx,
				&mut self.cursor,
				self.storage,
				self.start,
				self.end,
				self.scope,
				self.batch_size as u64,
			) {
				Ok(batch) => self.current_batch = batch.items.into_iter(),
				Err(e) => return Some(Err(e)),
			}
		}
	}
}

impl StandardMultiStore {
	pub fn range_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionRowRangeIter {
		self.range_narrow::<StorageRowKey>(ctx, storage, start, end, scope, batch_size)
	}

	pub fn range_partitioned_row(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<StoragePartitionedRowKey>,
		end: Bound<StoragePartitionedRowKey>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> MultiVersionPartitionedRowRangeIter {
		self.range_narrow::<StoragePartitionedRowKey>(ctx, storage, start, end, scope, batch_size)
	}

	pub fn range_narrow<L: PersistentRangeLayout>(
		&self,
		ctx: &Arc<TransactionContext>,
		storage: StorageId,
		start: Bound<L>,
		end: Bound<L>,
		scope: MultiVersionScope,
		batch_size: usize,
	) -> NarrowRangeIter<L> {
		NarrowRangeIter {
			store: self.clone(),
			ctx: ctx.clone(),
			cursor: NarrowRangeCursor::default(),
			storage,
			start,
			end,
			scope,
			batch_size,
			current_batch: Vec::new().into_iter(),
		}
	}
}

pub struct MultiVersionRangeRevIter {
	store: StandardMultiStore,
	ctx: Arc<TransactionContext>,
	cursor: MultiVersionRangeCursor,
	range: EncodedKeyRange,
	scope: MultiVersionScope,
	batch_size: usize,
	current_batch: vec::IntoIter<MultiVersionRow<TaggedKey>>,
}

impl Iterator for MultiVersionRangeRevIter {
	type Item = Result<MultiVersionRow<TaggedKey>, ValueError>;

	fn next(&mut self) -> Option<Self::Item> {
		loop {
			if let Some(item) = self.current_batch.next() {
				return Some(Ok(item));
			}
			if self.cursor.exhausted {
				return None;
			}
			match self.store.range_rev_next(
				&self.ctx,
				&mut self.cursor,
				self.range.clone(),
				self.scope,
				self.batch_size as u64,
			) {
				Ok(batch) => self.current_batch = batch.items.into_iter(),
				Err(e) => return Some(Err(e)),
			}
		}
	}
}

fn classify_key_range(range: &EncodedKeyRange) -> EntryKind {
	classify_range(range).unwrap_or(EntryKind::Multi)
}

fn make_range_bounds(range: &EncodedKeyRange) -> (Vec<u8>, Vec<u8>) {
	let start = match &range.start {
		Bound::Included(key) => key.as_ref().to_vec(),
		Bound::Excluded(key) => key.as_ref().to_vec(),
		Bound::Unbounded => vec![],
	};

	let end = match &range.end {
		Bound::Included(key) => key.as_ref().to_vec(),
		Bound::Excluded(key) => key.as_ref().to_vec(),
		Bound::Unbounded => vec![0xFFu8; 256],
	};

	(start, end)
}

pub struct NarrowRangeCursor<L: NarrowLayout> {
	pub commit: RangeCursor,
	pub persistent: Cursor<RangeStop, L>,
	pub exhausted: bool,
	commit_buf: Vec<RawEntry>,
}

impl<L: NarrowLayout> Default for NarrowRangeCursor<L> {
	fn default() -> Self {
		Self {
			commit: RangeCursor::default(),
			persistent: Cursor::default(),
			exhausted: false,
			commit_buf: Vec::new(),
		}
	}
}

pub type RowRangeCursor = NarrowRangeCursor<StorageRowKey>;

impl StandardMultiStore {
	pub fn range_next_row(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RowRangeCursor,
		storage: StorageId,
		start: Bound<StorageRowKey>,
		end: Bound<StorageRowKey>,
		scope: MultiVersionScope,
		batch_size: u64,
	) -> Result<MultiVersionBatch<StorageRowKey>, ValueError> {
		self.range_next_narrow::<StorageRowKey>(ctx, cursor, storage, start, end, scope, batch_size)
	}

	pub fn range_next_narrow<L: PersistentRangeLayout>(
		&self,
		ctx: &TransactionContext,
		cursor: &mut NarrowRangeCursor<L>,
		storage: StorageId,
		start: Bound<L>,
		end: Bound<L>,
		scope: MultiVersionScope,
		batch_size: u64,
	) -> Result<MultiVersionBatch<L>, ValueError> {
		if cursor.exhausted {
			return Ok(MultiVersionBatch {
				items: Vec::new(),
				has_more: false,
			});
		}

		if self.persistent.is_none() {
			cursor.persistent.finish();
		}

		let table = L::kind(storage);
		let batch_size = batch_size as usize;

		let enc_start = match &start {
			Bound::Included(k) | Bound::Excluded(k) => L::widen(storage, k),
			Bound::Unbounded => L::storage_start(storage),
		};
		let enc_end = match &end {
			Bound::Included(k) | Bound::Excluded(k) => L::widen(storage, k),
			Bound::Unbounded => L::storage_end(storage),
		};
		let commit_start = match &start {
			Bound::Excluded(_) => Bound::Excluded(enc_start.as_slice()),
			_ => Bound::Included(enc_start.as_slice()),
		};
		let commit_end = match &end {
			Bound::Excluded(_) => Bound::Excluded(enc_end.as_slice()),
			_ => Bound::Included(enc_end.as_slice()),
		};

		let mut collected: BTreeMap<L, (CommitVersion, Option<CowVec<u8>>)> = BTreeMap::new();

		while collected.len() < batch_size {
			if !cursor.commit.is_exhausted() {
				self.commit.range_next_into(
					table,
					&mut cursor.commit,
					commit_start,
					commit_end,
					scope,
					TIER_SCAN_CHUNK_SIZE,
					&mut cursor.commit_buf,
				);
				for entry in cursor.commit_buf.drain(..) {
					let Some(key) = L::narrow(table, &entry.key) else {
						continue;
					};
					merge_row(&mut collected, key, entry.version, entry.value);
				}
			}

			if let Some(persistent) = &self.persistent
				&& !cursor.persistent.is_exhausted()
			{
				let batch = L::range_next(
					ctx,
					persistent,
					&mut cursor.persistent,
					NarrowRangeRequest {
						table,
						start: bound_ref(&start),
						end: bound_ref(&end),
						scope,
						batch_size: TIER_SCAN_CHUNK_SIZE,
						descending: false,
					},
				)?;
				for entry in batch.entries {
					merge_row(&mut collected, entry.key, entry.version, entry.value);
				}
			}

			if let Some(h) = forward_horizon_narrow(table, cursor) {
				collected.retain(|k, _| *k <= h);
				if let Some(last) = cursor.commit.last_key()
					&& L::narrow(table, last).is_some_and(|n| n > h)
				{
					cursor.commit.resume(L::widen(storage, &h));
				}
				if cursor.persistent.last_key().is_some_and(|last| *last > h)
					|| (self.persistent.is_some()
						&& cursor.persistent.is_exhausted() && !cursor.commit.is_exhausted())
				{
					cursor.persistent.resume(h);
				}
			}

			#[cfg(test)]
			pass_interlock();

			if cursor.commit.is_exhausted() && cursor.persistent.is_exhausted() {
				cursor.exhausted = true;
				break;
			}
		}

		let items: Vec<MultiVersionRow<L>> = collected
			.into_iter()
			.filter_map(|(key, (v, value))| {
				value.map(|val| MultiVersionRow {
					key,
					bytes: EncodedBytes(val),
					version: v,
				})
			})
			.collect();

		Ok(MultiVersionBatch {
			items,
			has_more: !cursor.exhausted,
		})
	}
}

fn forward_horizon_narrow<L: NarrowLayout>(table: EntryKind, cursor: &NarrowRangeCursor<L>) -> Option<L> {
	let mut horizon: Option<L> = None;
	if !cursor.commit.is_exhausted() {
		horizon = Some(L::narrow(table, cursor.commit.last_key()?)?);
	}
	if !cursor.persistent.is_exhausted() {
		let last = *cursor.persistent.last_key()?;
		horizon = Some(match horizon {
			None => last,
			Some(prev) => {
				if last < prev {
					last
				} else {
					prev
				}
			}
		});
	}
	horizon
}

fn bound_ref<K>(bound: &Bound<K>) -> Bound<&K> {
	match bound {
		Bound::Included(k) => Bound::Included(k),
		Bound::Excluded(k) => Bound::Excluded(k),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn merge_row<K: Ord>(
	collected: &mut BTreeMap<K, (CommitVersion, Option<CowVec<u8>>)>,
	key: K,
	version: CommitVersion,
	value: Option<CowVec<u8>>,
) {
	match collected.entry(key) {
		Entry::Vacant(slot) => {
			slot.insert((version, value));
		}
		Entry::Occupied(mut slot) => {
			if version > slot.get().0 {
				slot.insert((version, value));
			}
		}
	}
}

#[cfg(all(test, feature = "sqlite", not(target_arch = "wasm32")))]
mod tests;
