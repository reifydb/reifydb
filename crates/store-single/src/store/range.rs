// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Bound, sync::atomic::Ordering};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_core::interface::store::SingleVersionRow;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, reifydb_assertions, util::cowvec::CowVec};
use tracing::instrument;

use crate::{
	SingleVersionBatch, SingleVersionRange, SingleVersionRangeRev,
	store::{Direction, StandardSingleStore, scan_page::ScanPage},
	tier::{RangeBatch, RangeCursor, TierStorage},
};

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
	pub(crate) fn merge_tiers(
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
		let mut page = batch_size.clamp(ScanPage::MIN.keys(), ScanPage::MAX.keys()) as usize;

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
			page = (page * 2).min(ScanPage::MAX.keys() as usize);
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
