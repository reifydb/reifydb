// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Bound, sync::Arc};

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::interface::store::MultiVersionBatch;
use reifydb_model::{
	common::CommitVersion,
	key::{any::TaggedKey, row::StorageRowKey},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::{MultiVersionScope, RangeBatch, RangeCursor};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};

#[cfg(test)]
use crate::store::multi::tests;
use crate::{
	store::{
		StandardMultiStore,
		multi::{
			MultiVersionRangeCursor, MultiVersionRangeIter, MultiVersionRangeRevIter, TIER_SCAN_CHUNK_SIZE,
			classify_key_range,
			horizon::{
				apply_forward_horizon, apply_reverse_horizon, mark_unconfigured_exhausted,
				reads_persistent, reread_persistent_absent_before_its_table,
			},
			make_range_bounds,
			scan::{
				TierScanQuery, decode_range_rows, merge_tier_batch, scan_tier_chunk,
				scan_tier_chunk_rev,
			},
		},
	},
	tier::{
		TierStorage,
		persistent::MultiPersistentTier,
		range::{ServedChunk, resume_after},
	},
};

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

		let table = classify_key_range(&range);
		mark_unconfigured_exhausted(self, table, cursor);
		let reads_persistent = reads_persistent(self, table);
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

			if reads_persistent && !cursor.persistent.is_exhausted() {
				self.step_persistent_cached(ctx, &scan, cursor, &mut collected, false)?;
			}

			apply_forward_horizon(cursor, &mut collected, reads_persistent);

			#[cfg(test)]
			tests::pass_interlock();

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

	pub(crate) fn range_rev_next(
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

		let table = classify_key_range(&range);
		mark_unconfigured_exhausted(self, table, cursor);
		let reads_persistent = reads_persistent(self, table);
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

			if reads_persistent && !cursor.persistent.is_exhausted() {
				self.step_persistent_cached(ctx, &scan, cursor, &mut collected, true)?;
			}

			apply_reverse_horizon(cursor, &mut collected, reads_persistent);

			#[cfg(test)]
			tests::pass_interlock();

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
		tests::read_interlock();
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
