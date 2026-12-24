// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, btree_map::Entry},
	ops::{Bound, RangeBounds},
};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::interface::store::{EntryKind, MultiVersionBatch, MultiVersionRow};
use reifydb_model::{common::CommitVersion, error::diagnostic::internal::internal, key::any::TaggedKey};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::{MultiVersionScope, RangeBatch, RangeCursor, store::CommitStore};
use reifydb_value::{
	error,
	error::ValueError,
	util::{cowvec::CowVec, hex::display},
};

use crate::{
	store::multi::TIER_SCAN_CHUNK_SIZE,
	tier::{TierStorage, persistent::MultiPersistentTier},
};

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
pub(crate) fn merge_tier_batch(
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
pub(crate) fn decode_range_rows(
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
pub(crate) fn step_all_tiers(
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
