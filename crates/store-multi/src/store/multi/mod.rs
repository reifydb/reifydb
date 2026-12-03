// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod keys;

mod horizon;
mod narrow;
mod point;
mod range;
mod scan;

use std::{
	collections::{BTreeMap, HashMap},
	ops::Bound,
	sync::Arc,
	vec,
};

use keys::Keys;
use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::{
	common::CommitVersion,
	delta::{Delta, SetPre},
	event::metric::{MultiDelete, MultiWrite, PriorSize},
	interface::{
		catalog::storage::StorageId,
		store::{
			EntryKind, MultiVersionBatch, MultiVersionRow, MultiVersionStore, classify_key_of,
			classify_range,
		},
	},
	key::{
		any::TaggedKey,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store::coverage::cursor::Cursor;
use reifydb_store_commit::{MultiVersionScope, RangeCursor, RangeStop, RawEntry, TierBatch, store::CommitStore};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};

use super::StandardMultiStore;
use crate::{
	store::multi::scan::{TierScanQuery, collected_to_batch, step_all_tiers},
	tier::{
		persistent::{MultiPersistentTier, PersistentRangeLayout},
		range::NarrowLayout,
	},
};

const TIER_SCAN_CHUNK_SIZE: usize = 32;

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

pub fn scan_tiers_latest(
	ctx: &TransactionContext,
	buffer: Option<&CommitStore>,
	persistent: Option<&MultiPersistentTier>,
	range: EncodedKeyRange,
	scope: MultiVersionScope,
	keys_max: Keys,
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

	while collected.len() < keys_max.keys() {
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

#[cfg(all(test, feature = "sqlite", not(target_arch = "wasm32")))]
mod tests;
