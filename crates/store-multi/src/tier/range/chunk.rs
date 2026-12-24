// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, sync::atomic::Ordering};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{
	interface::store::cursor::Cursor,
	key::{
		row::StorageRowKey,
		typed::{BoundedKey, DenseKey, Edge, range::KeyRange},
	},
};
use reifydb_store_commit::{MultiVersionScope, RangeBatch, RangeCursor, RawEntry};
use reifydb_value::reifydb_assertions;

use crate::{
	cache::{
		coverage::{cursor::ServedChunk as TierChunk, interval::Interval, plan::Segment},
		range::{Materialize, RangeDomain, RangeRows},
	},
	tier::range::{
		MultiDomain, MultiRangeTier, MultiRow, NarrowLayout, PartitionId, ServedChunk, narrow, narrow_bound,
		stops_in_band,
	},
};

impl MultiRangeTier {
	pub fn materialize_scanned_chunk(
		&self,
		table: EntryKind,
		lo: &EncodedKey,
		through: &EncodedKey,
		entries: &[RawEntry],
		head_token: u64,
		retractions: u64,
	) -> bool {
		if !table.caches_ranges() {
			return false;
		}
		let (Some(lo), Some(through)) =
			(narrow_bound(table, lo.as_slice()), narrow_bound(table, through.as_slice()))
		else {
			return false;
		};
		let rows: RangeRows<MultiDomain> = entries
			.iter()
			.filter_map(|entry| {
				narrow(table, &entry.key).map(|key| {
					(
						key,
						MultiRow {
							version: entry.version,
							value: entry.value.clone(),
						},
					)
				})
			})
			.collect();
		let proven = just_past(&through);
		self.tier.raise_head(table, &lo, &proven, rows.first().map(|(key, _)| key), head_token);
		let Some(start) = anchor(table, &lo, &rows) else {
			return false;
		};
		if !proven.covers(&start) {
			return false;
		}
		let Some(scan) = self.tier.plan_scan(table, &KeyRange::new(Bound::Included(start), bound(&through)))
		else {
			return false;
		};
		if self.tier.retractions() != retractions {
			return false;
		}
		let span = Interval::new(Edge::Key(start), proven);
		matches!(self.tier.materialize(&scan, &span, &rows), Materialize::Materialized)
	}

	#[allow(clippy::too_many_arguments)]
	pub fn serve_persistent_chunk(
		&self,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: &[u8],
		end: &[u8],
		scope: MultiVersionScope,
		batch_size: usize,
		descending: bool,
	) -> ServedChunk {
		if descending || !table.caches_ranges() {
			return ServedChunk::Gap;
		}
		let (Some(range_lo), Some(range_hi)) = (narrow_bound(table, start), narrow_bound(table, end)) else {
			return ServedChunk::Gap;
		};
		let hi = just_past(&range_hi);
		if hi <= range_lo {
			return ServedChunk::Gap;
		}
		let lo = match cursor.last_key() {
			Some(last) if last.as_slice() >= start => match narrow(table, last) {
				Some(last) => match last.successor() {
					Some(next) => Edge::Key(next),
					None => return ServedChunk::Gap,
				},
				None => return ServedChunk::Gap,
			},
			_ => range_lo,
		};
		if hi <= lo {
			return ServedChunk::Gap;
		}
		let Some(low) = lo.lowest() else {
			return ServedChunk::Gap;
		};

		let Some(scan) = self.tier.plan_scan(table, &KeyRange::new(Bound::Included(low), bound(&range_hi)))
		else {
			return self.chunk_proven_empty(table, &lo, &range_hi, cursor);
		};
		let Some(Segment::Resident(segment)) = scan.segments().first() else {
			return self.chunk_proven_empty(table, &lo, &range_hi, cursor);
		};
		let Some(at) = segment.start.anchor() else {
			return ServedChunk::Gap;
		};
		let partition = PartitionId::of(table, &at);
		let counters = &self.serves[self.tier.shard_index(&partition)];
		if scan.advanced() {
			counters.head_advances.fetch_add(1, Ordering::Relaxed);
		}

		let storage = partition.storage();
		let mut served = Cursor::<(), StorageRowKey>::new();
		let TierChunk::Served(rows) = self.tier.serve(&scan, segment, &mut served, batch_size) else {
			return ServedChunk::Gap;
		};
		let out: Vec<RawEntry> = rows
			.into_iter()
			.filter(|(_, row)| scope.contains(row.version))
			.map(|(key, row)| RawEntry {
				key: StorageRowKey::widen(storage, &key),
				version: row.version,
				value: row.value,
			})
			.collect();

		let exhausted = served.is_exhausted() && stops_in_band(table, end) && segment.end >= hi;
		if !exhausted && out.is_empty() {
			return ServedChunk::Gap;
		}
		counters.served.fetch_add(1, Ordering::Relaxed);
		counters.rows.fetch_add(out.len() as u64, Ordering::Relaxed);
		served_chunk(out, cursor, exhausted)
	}

	fn chunk_proven_empty(
		&self,
		table: EntryKind,
		lo: &Edge<StorageRowKey>,
		range_hi: &Edge<StorageRowKey>,
		cursor: &mut RangeCursor,
	) -> ServedChunk {
		if self.tier.head_proves_empty(table, lo, range_hi) {
			return served_chunk(Vec::new(), cursor, true);
		}
		ServedChunk::Gap
	}
}
pub(crate) fn just_past(end: &Edge<StorageRowKey>) -> Edge<StorageRowKey> {
	match end {
		Edge::Key(key) => Edge::just_past(key),
		other => other.clone(),
	}
}

pub(crate) fn bound(end: &Edge<StorageRowKey>) -> Bound<StorageRowKey> {
	match end {
		Edge::Bottom => Bound::Excluded(StorageRowKey::low()),
		Edge::Key(key) | Edge::AfterKey(key) => Bound::Included(*key),
		Edge::Top => Bound::Unbounded,
	}
}

fn anchor(table: EntryKind, lo: &Edge<StorageRowKey>, rows: &RangeRows<MultiDomain>) -> Option<StorageRowKey> {
	match lo {
		Edge::Bottom => {
			let (first, _) = rows.first()?;
			MultiDomain::span(&PartitionId::of(table, first)).0.lowest()
		}
		Edge::Key(key) => Some(*key),
		Edge::AfterKey(_) | Edge::Top => None,
	}
}

fn served_chunk(out: Vec<RawEntry>, cursor: &mut RangeCursor, exhausted: bool) -> ServedChunk {
	reifydb_assertions! {
		assert!(
			exhausted || !out.is_empty(),
			"a chunk that reports more must carry an entry, otherwise last_key never advances and the store's scan loop, which now ends only when every tier cursor is exhausted, spins forever"
		);
	}
	if let Some(last) = out.last() {
		cursor.advance(last.key.clone());
	}
	if exhausted {
		cursor.finish();
	}
	ServedChunk::Served(RangeBatch {
		entries: out,
		has_more: !exhausted,
	})
}
